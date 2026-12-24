#!/usr/bin/env bash
# The mixed-version check (a gate before tagging a release, docs/releasing.md):
# three nodes on this machine, against moto as the tutorials and the S3
# suites run it, start on a published release (OLD_VERSION, v0.17.6 by
# default), then move one node at a time to the binary built from this
# checkout (drain, stop, swap, start, wait for ready and `cluster status`).
# After each step it checks, through every node: the durable counter keeps
# every acknowledged write, `actors.call` works between every pair of nodes
# (and so between versions, both ways), alarms armed before the step fire
# once, secrets and env files are readable, WebSocket room clients receive
# every acknowledged publish, live or after catching up, and both versions'
# `cluster status` agree. While the cluster is mixed, both CLIs deploy,
# seal secrets, drain a node and make a backup.
#
# From 0.9.0 it is the proof of ADR 0043 (section 8), and goes on:
# - back and forward: one node returns to the old release and goes up
#   again, with the same checks, before anything is finalized;
# - tracing (ADR 0044): two new nodes export to a collector this script
#   runs, with --trace-sample 0. A client's `traceparent ...-01` forwarded
#   by a node of the old release is not followed; through a new node that
#   trusts it, it is, on both nodes;
# - edges return home (ADR 0040, section 14, from 0.10.0): after every
#   step each new node's rebalance pass is paused while a node of the
#   old release runs a minor version apart, and its moves and
#   the cold sockets its edges' homes took (old homes included) are noted;
# - writes held by a peer (ADR 0046, from a new side of 0.12): the app is
#   switched to the recorded-head format before its first node starts. A
#   deploy of a class with `writes = "peer-held"` (manifest 9) is refused
#   beside a node of the old release, naming it; with every node new it is
#   refused naming the floor; after `cluster upgrade finalize` it is
#   accepted, and a new tenure of that class names a witness. Until then
#   no ownership record the old node could meet names one (only strict
#   writes). The returning old node stops on the floor after the
#   finalize, and on manifest 9 once it is current (it reads the current
#   manifest before the floor), as the older release does;
# - no record written twice before the finalize (ADR 0046, from a new side
#   of 0.13): a holder writes its own ownership record a second time, or
#   takes its level back on its witness, only once the app's floor is at
#   0.13. With an old side of 0.12 the counter's class is deployed
#   `peer-held` on the old cluster, before the roll, and every later deploy
#   keeps it so; a few actors of it are written to through each node's
#   swap, so tenures held by a new node lose their witness and see it
#   return. Beside a node of the old release, and with every node new
#   before the finalize, each node's counters of both are at zero, with
#   records that name a witness (it fails without one rather than pass
#   empty: a tenure must have kept its holder and generation through a
#   swap of its witness). After the finalize, the witness of a fresh
#   tenure is drained under writes: its holder's counters rise (its record
#   written again, or its level resumed) and the tenure is the same;
# - move request ids (ADR 0017, amendment of 2026-12-10, from a new side
#   of 0.14): with every node new, before the finalize, two `actor move`
#   of one actor exit 0 and leave the key without an id that the old
#   release reads; after it they exit 0 and leave one key, the second's,
#   `<target>.<id>`, which the returning old node never reads (it stops on
#   the floor);
# - asset names protected across deploys (ADR 0030, amendment of
#   2026-12-11, from a new side of 0.14): with every node new, before the
#   finalize, an immutable name whose prefix is dropped can then change
#   its bytes (0.13.1's check, one version back) and every index stays
#   `wasmkeep-assets 1`, which the old release reads; after it the change
#   is refused and the name is carried in a `wasmkeep-assets 2` index,
#   which the returning old node never reads (it stops on the floor);
# - ended actors' records removed (ADR 0054, from a new side of 0.15):
#   with every node new, before the finalize, an actor deleted through
#   the new CLI leaves no `ended/` entry and keeps its record, which the
#   old release reads; after it, `cluster records backfill` finds that
#   actor, the nodes remove its record and last history, and a request
#   creates it again above the generation it had (the nodes run with a
#   test age of 45 s, the least the option takes);
# - released node leases removed (ADR 0020, amendment of 2026-11-27,
#   from a new side of 0.10): beside a node of the old release, the
#   lowest-id new node removes a lease released two days before, and
#   keeps one released a minute before;
# - removal cases: a leftover format-2 heartbeat across the first new
#   node's start, with both versions serving, and forget deleting it by
#   key; restore below floor 0.10 into a registered app refuses without
#   writes; a dormant uncleaned app refuses the new node, then serves
#   after `cluster markers clean`, above the marker's seed (from a new
#   side of 0.15, which has no such command: the refusal names 0.14, the
#   new CLI has no `cluster markers`, and the old CLI cleans);
# - one change marker per app (ADR 0028, amendment of 2026-12-18, from a
#   new side of 0.17): in a side app deployed by the old CLI, whose floor
#   is therefore the old minor version, node d of the new side serves; an
#   `app delete` by the old CLI, which writes no marker, stops node d
#   within a few seconds, as before the marker;
# - incarnations and `actor restore` (ADR 0049, amendment of 2026-12-22,
#   from a new side of 0.18): beside a node of the old release, a call
#   between two new nodes carries the caller's incarnation and one to or
#   from the old node does not; the new CLI refuses `actor restore`, naming
#   the node; a request of the old CLI waits at a new owner; and a
#   `wasmkeep-restore 2` request that reaches the old node as the owner is
#   refused by it and replaces nothing. A restore asked with the old CLI of
#   an actor the old node owns is done there and counted by nobody: the
#   actor's incarnation is another one after the upgrade. With every node
#   new a restore is done, and counted;
# - the wait after `actor restore` (ADR 0058, section 1.2, from a new side
#   of 0.19): beside a node of the old release the new CLI refuses it,
#   naming the node, and a `wasmkeep-restore 3` request that reaches the
#   old node as the owner is refused by it and replaces nothing. With every
#   node new the restored actor answers 503 with a retry time, then runs;
# - CLI skew: the old CLI against the finalized cluster (`deploy`,
#   `secrets set`, `cluster status`, `cluster drain`, `backup create`):
#   each works and is read rightly, or is refused and changes nothing;
# - the skew check (ADR 0043, section 5) with a started node: node d of
#   the new side, started into a side app beside a live heartbeat two
#   minor versions below, is never ready, names it and writes no lease;
# - the finalize with no live node (ADR 0043, "Not settled" 10, from
#   0.9.2): the side app's only node stopped on the old release refuses
#   it, naming that node; stopped on the new one, it is accepted, and the
#   old release then stops on that app's floor.
#
# Two modes, by the two binaries' minor versions:
# - the next minor version (0.12 beside v0.11.x): everything above. A new
#   side two minor versions or more ahead is refused: a cluster is
#   upgraded one minor version at a time;
# - the same minor version (a patch release: 0.11.1 beside v0.11.0): the
#   upgrade under load, the four paths below, one node back and up again,
#   and both CLIs on the mixed cluster. Nothing is gated between two
#   patches of one minor version, so the gate, the returning old node, the
#   tracing phase, the old CLI on a finalized cluster and the side app are
#   left out, and the nodes run without tracing.
#
# The new side's version. A gated format is written only by a `wasmkeep`
# of the next minor version, and a build of this checkout reports the
# workspace version, which the release's pull request bumps. Until then,
# MIXED_VERSION_NEW_VERSION=0.12.0 builds the new side with the test-only
# feature `test-version` of wasmkeep-cluster and WASMKEEP_TEST_VERSION
# (see its build.rs), into its own target directory: it reports
# `0.12.0+test.<commit>`. Without the variable the plain release build is
# used and nothing is overridden: the next-minor mode once the workspace
# version is ahead of OLD_VERSION, the same-minor mode otherwise.
#
# Needs gh (signed in), cosign 3, cargo with wasm32-wasip2, node (with a global
# WebSocket, 22 or later), curl (with --aws-sigv4), jq, and uv (for uvx)
# or moto_server. It downloads the old release once into
# target/mixed-version/cache/ and checks its SHA-256 against the release's
# SHA256SUMS and the value pinned below (or given). MIXED_VERSION_OLD_SRC names a new
# directory outside the checkout for old guest sources, or a completed
# extraction from a previous run of the same version. The run's data
# is removed at the end unless MIXED_VERSION_KEEP=1. Nodes and moto are
# stopped by the PIDs this script started, never by name.
#
# Exit status: 0 when every check passed, in every phase; 1 when
# one failed; 2 when the old version cannot be used (no pinned SHA-256,
# or more than one minor version below the new side).
#
# Usage: scripts/mixed-version.sh [OLD_VERSION]
#   OLD_VERSION (argument or variable, default v0.17.6): the release the
#   nodes start on. A version without a SHA-256 pinned below is refused
#   unless OLD_SHA256 gives the hash of its Linux x86_64 archive (from the
#   release's SHA256SUMS).
#   MIXED_VERSION_NEW_VERSION (unset): the version the new side is built
#   to report, X.Y.Z (the test-only override above). Unset: this
#   checkout's own version.
#   MIXED_VERSION_OLDER_VERSION (v0.10.1 when OLD_VERSION is v0.11.x,
#   else none): an older
#   release, started once after the finalize (next-minor mode): it must
#   stop on the gated manifest it cannot read (8 beside v0.8.x, 9 beside
#   v0.11.x), else on the floor.
#   It needs a pinned SHA-256.
#   MIXED_VERSION_CONNECTOR (default enabled, as this build carries it): whether the new side carries
#   the connector of ADR 0032 (`enabled`) or only reads its manifest lines
#   and secrets scope (`absent`). From 0.13 beside 0.12.x, a deploy with
#   `[connections]` and a `secrets set --connection` are refused beside
#   the old node, naming it and `connect`; before the finalize they are
#   refused naming the floor (enabled) or the release that carries the
#   connector (absent); after it the deploy is accepted in manifest format
#   10 and the returning old node stops on it (enabled), or refused again
#   naming the release (absent). From 0.14 beside 0.13.x (enabled), a
#   deploy with a `kind = "redis"` connection is refused beside the old
#   node, naming it, then before the finalize naming the floor, and
#   accepted after it. From 0.15 beside 0.14.x (enabled), the same for a
#   `kind = "mysql"` connection and a `kind = "nats"` one, and for a
#   postgres connection with `transaction-timeout-ms` (the binding of
#   transactions across calls, a connection key of 0.15).
#   From 0.15 to 0.16 the same for `pool-total` and `allow-connection`:
#   after the finalize every node shows its pool claim for the first
#   deploy and runs the version with the narrowed list for the second.
#   MIXED_VERSION_PORT_BASE (default 18100): client ports BASE+1..4,
#   cluster ports BASE+11..14, metrics BASE+21..24 (the fourth: node d,
#   of the side app), moto BASE+50, BASE+60 for the env file probe and
#   BASE+70 for the trace collector.
#   MIXED_VERSION_IDLE_SECS (default 15): the nodes' --idle-timeout-secs,
#   short so that a room and its pusher leave memory within a minute.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$PWD

# The SHA-256 of each known release's wasmkeep-<v>-x86_64-unknown-linux-gnu.tar.gz,
# as its SHA256SUMS asset lists it. Add the next release here.
declare -A PINNED_SHA256=(
  [v0.10.1]=3318e487bb698616d621aad8ac6a906a36d2012b8eaaa6aa56067c93a005e7ce
  [v0.11.0]=cdbd9c745696db0461622bf5938d967845d755f7cc259d529be8588eed53d0a8
  [v0.12.0]=62c8f3f1aeadb7472ad3d216377e0b879c1bfa73ea9ec4c78e9002feca87e513
  [v0.13.1]=11f0e561829fc076e9a9ca1a3fb6637fce166b9ebb77dd568b92061e6bec71c1
  [v0.14.0]=d0ce05565719fbc681290610f1124bebce23db9563e7c437eed41d5d70c0c62a
  [v0.14.1]=270bb4cdba7050ab41765da287593dd82477b4ceab0dbf20f76ec72fe1e1f34f
  [v0.15.0]=5fbdae7cec10dee46b8d6784877f3f3b8ceec83f0ec08ca03edef80cc2baef09
  [v0.15.1]=8e017d24e8341c4765de9bd9cbb657af29c9d6a104864ace10d581d48924270d
  [v0.16.0]=a19399b54eb1d0e81fe43e4c54ac49a9c55a58a92ea1cd942d708811faf9c5ad
  [v0.16.1]=f591939bfac09531690ca86c2e49b3144f7393c9b355562d0b7d86e0c93e93f7
  [v0.17.0]=d9878d5b1a7e35ac16e5fa7f768030a5ed15e6125774989312ece005276a29c9
  [v0.17.1]=c7cb5264187a2fc28f51837e6220bf5b5e2abc3d23661cd1be4d047793381679
  [v0.17.2]=b5834db240cb1719e703bee75912f80129071853f8d814c337c54709f45d7189
  [v0.17.3]=505ae591fe2e762da755cf8f20cf1afa9ccbc76844061e24b313c332d600eb3f
  [v0.17.4]=4a3ae5a23e7bfc7d67c2631dae6ccecb5cef54aa07250b4d0da5497e8e3caabf
  [v0.17.5]=4106bef1fb1cfac9601b58f9cca5549157715cbd75dc9dc0b183d0c709a11a98
  [v0.17.6]=7ca1fd0a9c7ce7a33d96b3b231715f32943d808713acc881cf13bdd06d945877
  [v0.18.0]=87d07f09d78c9c4689b88cff705bbd0bd687dad28c30617377e79ba6ca076d2a
  [v0.18.1]=750463b8b1448c17e4d0c4d7050d769535f6daae9aca18507b3c5d5f0c8bda3d
  [v0.18.2]=0783e3094e78ee637d86c013933ca346299073c18023bf2013783bf3a1a7c85a
  [v0.18.3]=9918d8a0c8a343206ee251274be721f95952693afa041f5b09804523630e6df8
)
OLD_VERSION=${1:-${OLD_VERSION:-v0.17.6}}
[[ $OLD_VERSION =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "OLD_VERSION '$OLD_VERSION' is not vX.Y.Z" >&2; exit 2; }
old_short=${OLD_VERSION#v}
OLD_ASSET=wasmkeep-$old_short-x86_64-unknown-linux-gnu.tar.gz
OLD_SHA256=${OLD_SHA256:-${PINNED_SHA256[$OLD_VERSION]:-}}
if [ -z "$OLD_SHA256" ]; then
  echo "no SHA-256 pinned for $OLD_VERSION: add it to PINNED_SHA256, or give" \
    "OLD_SHA256=<the hash of $OLD_ASSET from the release's SHA256SUMS>" >&2
  exit 2
fi
# Whether VERSION is older than 0.8.0, which first refused an env file
# its group can read.
before_080() { [ "$(printf '%s\n0.8.0\n' "$1" | sort -V | head -1)" != 0.8.0 ]; }
MOTO_VERSION=5.2.5
idle_secs=${MIXED_VERSION_IDLE_SECS:-15}
APP=mv/test
BUCKET=s3://mixed-version
NODES=(a b c)
base=${MIXED_VERSION_PORT_BASE:-18100}
mv_dir=${MIXED_VERSION_DIR:-$root/target/mixed-version}
cache=$mv_dir/cache
started_at=$SECONDS

[ "$(uname -sm)" = "Linux x86_64" ] || { echo "the $old_short binary used here is for Linux x86_64" >&2; exit 1; }
require_cosign() {
  command -v cosign >/dev/null || { echo 'cosign 3 is required: install it to verify SHA256SUMS' >&2; exit 1; }
}
require_cosign
for tool in gh cargo node curl jq; do
  command -v "$tool" >/dev/null || { echo "needs $tool" >&2; exit 1; }
done

declare -A port cport mport pid bin
i=1
for n in "${NODES[@]}"; do
  port[$n]=$((base + i)); cport[$n]=$((base + 10 + i)); mport[$n]=$((base + 20 + i)); i=$((i + 1))
done
# Node d serves a side app of its own (the skew check and the finalize
# with no live node), never the test app.
port[d]=$((base + 4)); cport[d]=$((base + 14)); mport[d]=$((base + 24))
moto_port=$((base + 50))
sink_port=$((base + 70))
for p in "${port[@]}" "${cport[@]}" "${mport[@]}" "$moto_port" $((base + 60)) "$sink_port"; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
    echo "port $p is in use: set MIXED_VERSION_PORT_BASE" >&2; exit 1
  fi
done

# ---------------------------------------------------------------- report
report=$mv_dir/report.txt
fails=0
phase=upgrade
# Per step, in order: its phase, checks passed and failed, and its time.
steps=()
declare -A step_phase step_pass step_fail step_t0 step_secs
log() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*" | tee -a "$report"; }
pass() { log "PASS [$step] $*"; step_pass[$step]=$(( ${step_pass[$step]:-0} + 1 )); }
note() { log "NOTE [$step] $*"; }
# Every phase counts, the move back included.
fail() {
  log "FAIL [$step] $*"; fails=$((fails + 1))
  step_fail[$step]=$(( ${step_fail[$step]:-0} + 1 ))
}
begin() { # begin STEP: the steps that follow are counted under it
  [ -z "${step:-}" ] || step_secs[$step]=$(( SECONDS - ${step_t0[$step]:-$SECONDS} ))
  step=$1; steps+=("$1"); step_phase[$1]=$phase; step_t0[$1]=$SECONDS
}
step=setup

# ---------------------------------------------------------------- binaries
mkdir -p "$mv_dir"
run=$(mktemp -d "$mv_dir/run.XXXXXX")
trap 'rm -rf "$run"' EXIT
# Downloads a release's Linux x86_64 archive once, checks it against the
# release's SHA256SUMS, and on every run (a cached archive included: the
# pin is the gate's) against the pinned hash: the binary in RELEASE_BIN.
fetch_release() { # fetch_release VERSION SHA256
  local asset=wasmkeep-${1#v}-x86_64-unknown-linux-gnu.tar.gz dir=$cache/$1
  local unpack got
  mkdir -p "$dir"
  if [ ! -f "$dir/$asset" ]; then
    gh release download "$1" --repo WasmKeep/wasmkeep --pattern "$asset" --dir "$dir"
  fi
  if [ ! -f "$dir/SHA256SUMS" ] || [ ! -f "$dir/SHA256SUMS.sigstore.json" ]; then
    gh release download "$1" --repo WasmKeep/wasmkeep --pattern SHA256SUMS \
      --pattern SHA256SUMS.sigstore.json --dir "$dir" --clobber
  fi
  bash scripts/verify-sums.sh "$1" "$dir" "$asset"
  echo "$2  $dir/$asset" | sha256sum --strict --quiet -c - \
    || { echo "$dir/$asset does not match the pinned SHA-256" >&2; exit 2; }
  unpack=$(mktemp -d "$run/$1.XXXXXX")
  tar -xzf "$dir/$asset" -C "$unpack"
  RELEASE_BIN=$unpack/${asset%.tar.gz}/wasmkeep
  got=$("$RELEASE_BIN" --version)
  [ "$got" = "wasmkeep ${1#v}" ] || { echo "$1 reports '$got'" >&2; exit 2; }
}
fetch_release "$OLD_VERSION" "$OLD_SHA256"
old_bin=$RELEASE_BIN
# The new side: this checkout's release build, or, when asked, the same
# build reporting another version (the test-only feature, in a target
# directory of its own so that target/release never holds a binary with
# another version's name).
minor_of() { local v=${1%%[-+]*}; echo "${v%.*}"; }
NEW_VERSION=${MIXED_VERSION_NEW_VERSION:-}
if [ -n "$NEW_VERSION" ]; then
  [[ $NEW_VERSION =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || {
    echo "MIXED_VERSION_NEW_VERSION '$NEW_VERSION' is not X.Y.Z" >&2; exit 2; }
  WASMKEEP_TEST_VERSION=$NEW_VERSION cargo build --release --locked -p wasmkeep-cli \
    --features wasmkeep-cluster/test-version --target-dir "$mv_dir/build"
  new_bin=$mv_dir/build/release/wasmkeep
else
  cargo build --release --locked -p wasmkeep-cli --target-dir "$root/target"
  new_bin=$root/target/release/wasmkeep
fi
old_label=$("$old_bin" --version | cut -d' ' -f2)
new_label=$("$new_bin" --version | cut -d' ' -f2)
[ "$old_label" != "$new_label" ] || { echo "both binaries report $old_label" >&2; exit 1; }
new_minor=$(minor_of "$new_label")
old_minor=$(minor_of "$old_label")
if [ -n "$NEW_VERSION" ]; then
  case $new_label in "$NEW_VERSION"+test*) ;; *) echo "the new side reports $new_label, not $NEW_VERSION+test" >&2; exit 1 ;; esac
else
  case $new_label in *+test*) echo "the new side reports a test version, $new_label, and none was asked for" >&2; exit 1 ;; esac
fi
# The mode: whether anything is gated between the two binaries.
if [ "$new_minor" = "$old_minor" ]; then
  gated=0
  mode="same minor version ($old_minor): the upgrade under load and both CLIs on the mixed cluster; no gate, no returning old node, no tracing phase (MIXED_VERSION_NEW_VERSION builds the new side as another version)"
else
  gated=1
  mode="next minor version ($old_minor -> $new_minor): every phase"
fi
echo "mixed-version: $OLD_VERSION -> $new_label, $mode"
# Whether minor version A is B or later.
minor_ge() { [ "$(printf '%s\n%s\n' "$1" "$2" | sort -V | head -1)" = "$2" ]; }
# A rolling upgrade is one minor version (ADR 0043, section 5): a node
# refuses to start beside a live node two minor versions away.
if [ $gated = 1 ]; then
  old_next=${old_minor%.*}.$(( ${old_minor#*.} + 1 ))
  [ "$new_minor" = "$old_next" ] || {
    echo "the new side is $new_minor, not the minor version after $old_minor ($old_next):" \
      "a cluster is upgraded one minor version at a time" >&2; exit 2; }
fi
# Gate the format introduced by the new minor version.
gate_manifest=0
gate_peer_held=0
gate_connect=0
gate_redis=0
gate_mysql=0
gate_nats=0
gate_pgtx=0
gate_hosts=0
gate_pooltotal=0
gate_allowconnection=0
connector=${MIXED_VERSION_CONNECTOR:-enabled}
case $connector in enabled|absent) ;; *) echo "MIXED_VERSION_CONNECTOR is enabled or absent, not '$connector'" >&2; exit 2 ;; esac
if [ $gated = 1 ]; then
  minor_ge "$old_minor" 0.9 || gate_manifest=1
  # Writes held by a peer (ADR 0046, manifest 9): from 0.12.
  if minor_ge "$new_minor" 0.12 && ! minor_ge "$old_minor" 0.12; then gate_peer_held=1; fi
  # Connections (ADR 0032, manifest 10 and the `_connection` scope): from
  # 0.13.
  if minor_ge "$new_minor" 0.13 && ! minor_ge "$old_minor" 0.13; then gate_connect=1; fi
  # The Redis connector (ADR 0032, section 4, the word `connect-redis`):
  # from 0.14, when the new side carries connectors.
  if minor_ge "$new_minor" 0.14 && ! minor_ge "$old_minor" 0.14 && [ "$connector" = enabled ]; then
    gate_redis=1
  fi
  # The MySQL connector (ADR 0032, section 4, the word `connect-mysql`):
  # from 0.15, when the new side carries connectors.
  if minor_ge "$new_minor" 0.15 && ! minor_ge "$old_minor" 0.15 && [ "$connector" = enabled ]; then
    gate_mysql=1
  fi
  # The NATS connector (the word `connect-nats`): from 0.15, the same.
  if minor_ge "$new_minor" 0.15 && ! minor_ge "$old_minor" 0.15 && [ "$connector" = enabled ]; then
    gate_nats=1
  fi
  # Transactions across calls (the word `connect-postgres-transactions`,
  # and a binding's `transaction-timeout-ms`, a connection key of 0.15):
  # from 0.15, the same.
  if minor_ge "$new_minor" 0.15 && ! minor_ge "$old_minor" 0.15 && [ "$connector" = enabled ]; then
    gate_pgtx=1
  fi
  # A connection URL with several hosts (ADR 0032, amendment of
  # 2026-12-12): from 0.15, when the new side carries connectors.
  if minor_ge "$new_minor" 0.15 && ! minor_ge "$old_minor" 0.15 && [ "$connector" = enabled ]; then
    gate_hosts=1
  fi
  # A pool total for the whole cluster (ADR 0055, the connection key
  # `pool-total` and the word `pool-total`): from 0.16, when the new side
  # carries connectors.
  if minor_ge "$new_minor" 0.16 && ! minor_ge "$old_minor" 0.16 && [ "$connector" = enabled ]; then
    gate_pooltotal=1
    # A binding's allow-connection (ADR 0032, amendment of 2026-12-15)
    # has the same floor, with just the word `connect`.
    gate_allowconnection=1
  fi
fi
# A holder's second write of its record (ADR 0046): from a floor of 0.13.
gate_rewrite=0
if [ $gated = 1 ] && minor_ge "$new_minor" 0.13 && ! minor_ge "$old_minor" 0.13; then gate_rewrite=1; fi
# A move request's id in its key (ADR 0017, amendment of 2026-12-10):
# from a floor of 0.14.
gate_move_ids=0
if [ $gated = 1 ] && minor_ge "$new_minor" 0.14 && ! minor_ge "$old_minor" 0.14; then gate_move_ids=1; fi
# Asset names protected across deploys, `wasmkeep-assets 2` (ADR 0030,
# amendment of 2026-12-11): from a floor of 0.14.
gate_protected=0
if [ $gated = 1 ] && minor_ge "$new_minor" 0.14 && ! minor_ge "$old_minor" 0.14; then gate_protected=1; fi
# The removal of ended actors' records (ADR 0054): from a floor of 0.15.
gate_removed=0
if [ $gated = 1 ] && minor_ge "$new_minor" 0.15 && ! minor_ge "$old_minor" 0.15; then gate_removed=1; fi
# One change marker per app (ADR 0028, amendment of 2026-12-18): nodes
# rely on it from a floor of 0.17.
gate_marker=0
if [ $gated = 1 ] && minor_ge "$new_minor" 0.17 && ! minor_ge "$old_minor" 0.17; then gate_marker=1; fi
# Incarnations on calls, and operator restores that count in them (ADR
# 0049, amendment of 2026-12-22): a capability word, from 0.18.
# A restored actor's wait (ADR 0058, section 1.2): a capability word and the
# request's third version, from 0.19.
gate_restore_wait=0
if [ $gated = 1 ] && minor_ge "$new_minor" 0.19 && ! minor_ge "$old_minor" 0.19; then gate_restore_wait=1; fi
gate_incarnations=0
if [ $gated = 1 ] && minor_ge "$new_minor" 0.18 && ! minor_ge "$old_minor" 0.18; then gate_incarnations=1; fi
# Then the old side is 0.12, which has `peer-held`: the counter's class is
# deployed so on the old cluster and stays so through the roll. An older
# old side keeps its path: the class turns `peer-held` after the finalize.
held_flag=()
if [ $gate_rewrite = 1 ] && minor_ge "$old_minor" 0.12; then held_flag=(--writes t=peer-held); fi
held_early() { [ ${#held_flag[@]} -gt 0 ]; }
# This checkout's nodes read no per-actor marker, whatever version they
# report (ADR 0045, section 6, as built in 0.11): they refuse an app whose
# markers are not cleaned, so `cluster markers clean` runs before the first
# node is upgraded, as `cluster upgrade status` says, and an uncleaned app
# is refused at the end. The supported old side is 0.11 or later.
markers_required=1
minor_ge "$old_minor" 0.11 || {
  echo "the old side is $old_minor: this checkout's nodes read no per-actor marker and start" \
    "only on an app whose markers were cleaned, which needs the floor 0.10. Start from" \
    "v0.11.x" >&2; exit 2; }
# v0.10.1 remains the older release beside v0.11.x: after the finalize
# it must stop on the floor before any gated manifest is deployed.
older_bin=""; older_short=""
case $OLD_VERSION in
  v0.11.*) older_default=v0.10.1 ;;
  *) older_default="" ;;
esac
OLDER_VERSION=${MIXED_VERSION_OLDER_VERSION-$older_default}
if [ $gated = 1 ] && [ -n "$OLDER_VERSION" ]; then
  [ -n "${PINNED_SHA256[$OLDER_VERSION]:-}" ] || {
    echo "no SHA-256 pinned for MIXED_VERSION_OLDER_VERSION $OLDER_VERSION" >&2; exit 2; }
  fetch_release "$OLDER_VERSION" "${PINNED_SHA256[$OLDER_VERSION]}"
  older_bin=$RELEASE_BIN; older_short=${OLDER_VERSION#v}
fi
label() {
  if [ "$1" = "$old_bin" ]; then echo "$old_short"
  elif [ -n "$older_bin" ] && [ "$1" = "$older_bin" ]; then echo "$older_short"
  else echo "new"; fi
}

# ---------------------------------------------------------------- guests
# The app as built for the old release: the room classes and the front
# from its tree (its SDK); test-actor from this checkout (its WIT must not
# have changed since, and its probes are newer). The pusher is later
# redeployed from this checkout's SDK alone, against the old room, and then
# every room class from this checkout's SDK.
# Outside this checkout: inside it, the old crates would inherit this
# workspace's version (version.workspace) instead of their own.
old_src=${MIXED_VERSION_OLD_SRC:-${XDG_CACHE_HOME:-$HOME/.cache}/wasmkeep-mixed-version/src-$OLD_VERSION}
create_old_src() (
  if [ -e "$old_src" ] || [ -L "$old_src" ]; then
    echo "need a new directory for the old source: $old_src" >&2
    exit 2
  fi
  parent=$(dirname -- "$old_src")
  mkdir -p -- "$parent"
  stage=$(mktemp -d -- "$parent/.old-src.XXXXXX")
  trap 'rm -rf -- "$stage"' EXIT
  git archive "$OLD_VERSION" crates/wasmkeep-sdk crates/wasmkeep-wit \
    crates/wasmkeep-server/tests/guests/room-scaling \
    crates/wasmkeep-server/tests/guests/room-scaling-front rust-toolchain.toml \
    | tar -x -C "$stage"
  # The old crates inherit their version and settings from the old
  # workspace root: keep it, with only the members extracted here.
  git show "$OLD_VERSION:Cargo.toml" | python3 -c '
import re, sys
s = sys.stdin.read()
s = re.sub(r"(?ms)^members\s*=\s*\[.*?\]", "members = [\"crates/wasmkeep-sdk\", \"crates/wasmkeep-wit\"]", s, count=1)
s = re.sub(r"(?ms)^default-members\s*=\s*\[.*?\]\n?", "", s)
sys.stdout.write(s)' > "$stage/Cargo.toml"
  touch "$stage/.complete"
  mv -nT -- "$stage" "$old_src"
  [ ! -d "$stage" ] || { echo "old source appeared during extraction: $old_src" >&2; exit 2; }
)
if [ ! -f "$old_src/.complete" ]; then
  create_old_src
fi
guest() { (cd "$1" && cargo build -j 4 --release --locked --target wasm32-wasip2 --target-dir "$PWD/target" -q); }
guest "$old_src/crates/wasmkeep-server/tests/guests/room-scaling"
guest "$old_src/crates/wasmkeep-server/tests/guests/room-scaling-front"
guest crates/wasmkeep-server/tests/guests/room-scaling
guest crates/wasmkeep-server/tests/guests/test-actor
rel=target/wasm32-wasip2/release
old_room=$old_src/crates/wasmkeep-server/tests/guests/room-scaling/$rel/room_scaling_guest.wasm
old_front=$old_src/crates/wasmkeep-server/tests/guests/room-scaling-front/$rel/room_scaling_front.wasm
new_room=$root/crates/wasmkeep-server/tests/guests/room-scaling/$rel/room_scaling_guest.wasm
test_actor=$root/crates/wasmkeep-server/tests/guests/test-actor/$rel/test_actor.wasm

# ---------------------------------------------------------------- the run
: > "$report"
moto_pid=; clients_pid=; small_pid=; probe_pid=; bg_pid=; sink_pid=; held_writer=
cleanup() {
  local n
  for p in $probe_pid $bg_pid $clients_pid $small_pid $sink_pid $held_writer; do kill "$p" 2>/dev/null || true; done
  for n in "${NODES[@]}" d; do
    [ -z "${pid[$n]:-}" ] || kill -9 "${pid[$n]}" 2>/dev/null || true
  done
  # SIGTERM, which uvx passes on to moto (a SIGKILL would leave it running).
  [ -z "$moto_pid" ] || kill "$moto_pid" 2>/dev/null || true
  wait 2>/dev/null || true
  # Kept for a look when asked, or when an upgrade check failed.
  if [ "${MIXED_VERSION_KEEP:-0}" = 1 ] || [ "${fails:-0}" -gt 0 ]; then
    echo "kept $run" >&2
  else rm -rf "$run"; fi
}
trap cleanup EXIT
trap 'exit 143' TERM INT

if command -v moto_server >/dev/null; then moto=(moto_server)
elif command -v uvx >/dev/null; then moto=(uvx --quiet --from "moto[server]==$MOTO_VERSION" moto_server)
else echo "no S3 server: install uv (for uvx) or moto[server]==$MOTO_VERSION" >&2; exit 1
fi
"${moto[@]}" -p "$moto_port" >"$run/moto.log" 2>&1 &
moto_pid=$!
for k in $(seq 1 120); do
  curl -sf -o /dev/null "http://127.0.0.1:$moto_port/moto-api/" && break
  kill -0 "$moto_pid" 2>/dev/null && [ "$k" -lt 120 ] || { cat "$run/moto.log" >&2; exit 1; }
  sleep 1
done
curl -sf -X PUT -H 'Content-Length: 0' "http://127.0.0.1:$moto_port/mixed-version" >/dev/null
# Where both CLIs' `backup create` write.
curl -sf -X PUT -H 'Content-Length: 0' "http://127.0.0.1:$moto_port/mixed-version-backup" >/dev/null
BACKUP=s3://mixed-version-backup

# The trace collector (ADR 0044): what each node exports, one file a node.
node scripts/mixed-version/otlp-sink.mjs "$run/otlp" "$sink_port" > "$run/otlp-sink.log" 2>&1 &
sink_pid=$!
for k in $(seq 1 50); do
  curl -sf -o /dev/null "http://127.0.0.1:$sink_port/" && break
  kill -0 "$sink_pid" 2>/dev/null && [ "$k" -lt 50 ] || { cat "$run/otlp-sink.log" >&2; exit 1; }
  sleep 0.2
done
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1 \
  AWS_ENDPOINT=http://127.0.0.1:$moto_port AWS_ALLOW_HTTP=true

# Env file and secrets key in the documented layout: mode 600, the
# service's own (docs/deploy/three-nodes.md, upgrading-to-0.8.md).
mkdir -m 700 "$run/etc"
# chmod as well as the umask: a default ACL on the directory wins over it.
(umask 077; printf 'MV_ENV=from-env-file\n' > "$run/etc/t.env"); chmod 600 "$run/etc/t.env"
"$old_bin" secrets new-key --out "$run/etc/secrets.key" >/dev/null

old() { "$old_bin" "$@"; }
new() { "$new_bin" "$@"; }

# Node b has a smaller instance pool (180 resident actors, the rest the
# front's), so that a few dozen wake-ups put it past placement's floor (a
# fifth of its capacity): the apart refusal needs a sender that places.
declare -A extra=([a]="" [b]="--max-instances 200" [c]="")
# What a node of this checkout runs with besides: tracing on a and b, to
# the collector above, with no trace sampled by a draw (--trace-sample 0),
# so that a span exported is one whose flag was followed. Node a trusts the
# flag a client sends; b does not; c has tracing off.
declare -A extra_new=(
  [a]="--otlp-endpoint http://127.0.0.1:$sink_port/a --trace-sample 0 --trace-trust-incoming"
  [b]="--otlp-endpoint http://127.0.0.1:$sink_port/b --trace-sample 0"
  [c]="")
# Between two patches of one minor version the tracing phase is not run.
[ $gated = 1 ] || extra_new=([a]="" [b]="" [c]="")
# Ended records old after 45 s, not a day, so a removal is seen here: the
# least the hidden option takes is the late-request bound, 40 s (#611).
if [ $gate_removed = 1 ]; then
  for n in a b c; do extra_new[$n]="${extra_new[$n]} --ended-record-age-ms-for-tests 45000"; done
fi
start_node() { # start_node ID BINARY
  local n=$1 b=$2 more=""
  [ "$b" != "$new_bin" ] || more=${extra_new[$n]}
  mkdir -p "$run/$n/data" "$run/$n/cache"; chmod 700 "$run/$n" "$run/$n/data" "$run/$n/cache"
  echo "=== $(date -u +%T) start $(label "$b") ($("$b" --version))" >> "$run/$n.log"
  # shellcheck disable=SC2086 # extra and more hold whole flags
  "$b" serve --app "$APP" --bucket "$BUCKET" --node-id "$n" \
    --data-dir "$run/$n/data" --cache-dir "$run/$n/cache" \
    --listen "127.0.0.1:${port[$n]}" --advertise "http://127.0.0.1:${port[$n]}" \
    --cluster-listen "127.0.0.1:${cport[$n]}" --cluster-advertise "https://127.0.0.1:${cport[$n]}" \
    --metrics-listen "127.0.0.1:${mport[$n]}" --idle-timeout-secs "$idle_secs" ${extra[$n]} $more \
    --env "t=$run/etc/t.env" --secrets-key "$run/etc/secrets.key" \
    >> "$run/$n.log" 2>&1 &
  pid[$n]=$!; bin[$n]=$b
}
# The sum of a node's metric NAME over the series whose labels contain
# MATCH (all of them without it).
metric() { # metric ID NAME [MATCH]
  curl -s -m 5 "http://127.0.0.1:${mport[$1]}/metrics" 2>/dev/null | awk -v n="$2" -v m="${3:-}" '
    { split($1, f, "{") } f[1] == n && index($1, m) { s += $NF } END { printf "%d\n", s + 0 }'
}
wait_ready() { # wait_ready ID SECS
  local n=$1 deadline=$((SECONDS + ${2:-90}))
  until curl -sf -o /dev/null "http://127.0.0.1:${port[$n]}/_wasmkeep/ready"; do
    if ! kill -0 "${pid[$n]}" 2>/dev/null; then
      fail "node $n ($(label "${bin[$n]}")) exited before ready: $(tail -n 5 "$run/$n.log" | tr '\n' ' ')"
      return 1
    fi
    [ $SECONDS -lt $deadline ] || { fail "node $n not ready after ${2:-90}s"; return 1; }
    sleep 0.5
  done
}
stop_node() { # SIGTERM, a clean stop; SIGKILL after 60 s, reported
  local n=$1 deadline=$((SECONDS + 60))
  kill -TERM "${pid[$n]}"
  while kill -0 "${pid[$n]}" 2>/dev/null; do
    if [ $SECONDS -ge $deadline ]; then
      fail "node $n did not stop within 60 s of SIGTERM; killed"
      kill -9 "${pid[$n]}"; break
    fi
    sleep 0.5
  done
  wait "${pid[$n]}" 2>/dev/null || true
  pid[$n]=
}
status_json() { new cluster status --bucket "$BUCKET" --json 2>/dev/null || true; }
# Wait until node N reports STATE (serving, drained) in `cluster status`.
wait_state() { # wait_state ID STATE SECS
  local n=$1 want=$2 deadline=$((SECONDS + ${3:-60})) got=
  while [ $SECONDS -lt $deadline ]; do
    got=$(new cluster status --bucket "$BUCKET" 2>/dev/null | awk -v n="$n" '$1 == n && $2 == "yes" { print $4 }')
    [ "$got" = "$want" ] && return 0
    sleep 1
  done
  fail "node $n is '${got:-not live}', not $want, after ${3:-60}s"
  return 1
}

# curl with the status first, then the x-wasmkeep-* headers, then the body.
req() { # req METHOD NODE PATH [curl args...]
  local m=$1 n=$2 p=$3; shift 3
  : > "$run/resp.head"; : > "$run/resp.body"
  curl -s -m 30 -X "$m" -D "$run/resp.head" -o "$run/resp.body" "$@" "http://127.0.0.1:${port[$n]}$p" >/dev/null || true
  RS=$(awk 'NR == 1 { print $2 }' "$run/resp.head"); RS=${RS:-000}
  RNODE=$(awk -F': ' 'tolower($1) == "x-wasmkeep-node" { gsub("\r", "", $2); print $2 }' "$run/resp.head")
  RB=$(cat "$run/resp.body")
}
# Retry a request on 503/000 (a hand-over, a node restarting), at most SECS.
req_retry() { # req_retry SECS METHOD NODE PATH [args...]
  local secs=$1; shift
  local deadline=$((SECONDS + secs))
  while :; do
    req "$@"
    case $RS in 503|000|502) ;; *) return 0 ;; esac
    # Every answer retried is kept: a refusal must not hide behind a retry.
    printf '%s %s via %s (%s): %s %s\n' "$(date -u +%T.%3N)" "$1 $3" "$2" \
      "$(label "${bin[$2]:-}")" "$RS" "$(head -c 100 "$run/resp.body" | tr '\n' ' ')" >> "$run/retries-$step.txt"
    [ $SECONDS -lt $deadline ] || return 0
    sleep 0.5
  done
}
retries() { # the answers retried in this step, counted by status
  [ -s "$run/retries-$step.txt" ] || return 0
  note "retried: $(awk '{ print $7 }' "$run/retries-$step.txt" | sort | uniq -c | tr -s ' ' | tr '\n' ' ')(first: $(head -1 "$run/retries-$step.txt" | cut -c1-160))"
}
# A request for an object of the bucket, signed with the test credentials:
# moto answers 403 to an unsigned read of an object a signed client wrote,
# and stores an empty object for a body sent as a form (curl's default
# type for --data-binary).
s3() { # s3 KEY [curl args...]
  local key=$1; shift
  curl -sf --aws-sigv4 "aws:amz:$AWS_REGION:s3" --user "$AWS_ACCESS_KEY_ID:$AWS_SECRET_ACCESS_KEY" \
    -H 'Content-Type: application/octet-stream' \
    "$@" "http://127.0.0.1:$moto_port/mixed-version/$key"
}
# A bucket object as moto holds it, or nothing.
s3obj() { s3 "$1" 2>/dev/null || true; }
holder() { # holder CLASS/NAME: the node owning it, - for none, ? when unknown
  new actor where --app "$APP" --bucket "$BUCKET" --json "$1" 2>/dev/null \
    | jq -r '.[0].owner // "-"' 2>/dev/null || echo "?"
}
# Have node N hold test-actor NAME: an actor move, checked through the
# answer header of a read. A read through N wakes an actor nobody holds
# there, so a fresh actor is often N's before its move is acted on, and a
# second move can follow within the same second. Nodes order the move
# requests of one actor by the bucket's last-modified time, in whole
# seconds on S3 and moto: of two written in one second the one whose
# target sorts first is kept and the other deleted. So no move is
# written when N already holds the actor, and none within 1.1 s of the
# last one of that actor.
declare -A moved_at # actor -> when its last move was written (ms)
pin_actor() { # pin_actor NAME ID
  local a=$1 n=$2 deadline=$((SECONDS + 40)) wait_ms
  if [ "$(holder "t/$a")" = "$n" ]; then
    req GET "$n" "/actor/t/$a/fired"
    [ "$RNODE" != "$n" ] || return 0
  fi
  wait_ms=$(( ${moved_at[$a]:-0} + 1100 - $(now_ms) ))
  [ "$wait_ms" -le 0 ] || sleep "$(awk -v ms="$wait_ms" 'BEGIN { printf "%.3f", ms / 1000 }')"
  moved_at[$a]=$(now_ms)
  new actor move --app "$APP" --bucket "$BUCKET" "t/$a" --to "$n" > "$run/move.txt" 2>&1 || true
  while [ $SECONDS -lt $deadline ]; do
    req GET "$n" "/actor/t/$a/fired"
    [ "$RNODE" = "$n" ] && return 0
    sleep 1
  done
  fail "t/$a is not on $n after a move (answered by '${RNODE}', $RS; held by $(holder "t/$a"); the move said: $(tr '\n' ' ' < "$run/move.txt" | cut -c1-300))"
  return 1
}
pin() { pin_actor "at-$1" "$1"; }

# The last key segment of each move request of test-actor NAME (`t/NAME`),
# listed from moto: `<target>`, or `<target>.<id>` from the floor at 0.14.
move_keys() { # move_keys NAME
  local hex; hex=$(printf %s "$1" | od -An -tx1 | tr -d ' \n')
  curl -sf "http://127.0.0.1:$moto_port/mixed-version?list-type=2&prefix=state/mv/test/moves/t/$hex/" \
    | grep -o '<Key>[^<]*</Key>' | sed 's/<\/Key>$//; s/.*\///' | sort | tr '\n' ' '
}
# Two `actor move` of test-actor NAME, one after the other, to a node id
# nobody has (`--force`: no node acts on it; it expires in 5 minutes):
# their exit statuses in MV1 and MV2, the keys left in MVKEYS.
move_twice() { # move_twice NAME
  run_cli "move-$1-1" new actor move --app "$APP" --bucket "$BUCKET" "t/$1" --to mv-nobody --force
  MV1=$RC
  run_cli "move-$1-2" new actor move --app "$APP" --bucket "$BUCKET" "t/$1" --to mv-nobody --force
  MV2=$RC
  MVKEYS=$(move_keys "$1")
}

# The keys under PREFIX (from the bucket's root), listed from moto, on one
# line.
bucket_keys() { # bucket_keys PREFIX
  curl -sf "http://127.0.0.1:$moto_port/mixed-version?list-type=2&prefix=$1" \
    | grep -o '<Key>[^<]*</Key>' | sed 's/^<Key>//; s/<\/Key>$//' | tr '\n' ' '
}
# Line N of the object KEY, read from moto (signed, as `s3` explains).
bucket_line() { # bucket_line KEY N
  s3obj "$1" | sed -n "$2p"
}

# An assets-only deploy by the new CLI of one file, `static/NAME.js`
# holding BODY, under the immutable prefix `static/` or not.
assets_deploy() { # assets_deploy STEP NAME BODY IMMUTABLE (0 or 1)
  local dir="$run/assets/$1" imm=()
  mkdir -p "$dir/static"
  printf '%s\n' "$3" > "$dir/static/$2.js"
  [ "$4" = 0 ] || imm=(--assets-immutable static/)
  run_cli "$1" new deploy --no-project --app "$APP" --bucket "$BUCKET" --assets "$dir" "${imm[@]}" --yes
}
# How many of the app's assets indexes are of the first form and of the
# second (`wasmkeep-assets 1`, `2`), listed and read from moto: "N1 N2".
# The listing may be unsigned; each object is read signed (`s3obj`), or
# moto answers 403 and no index is counted.
index_forms() {
  local key one=0 two=0
  for key in $(curl -sf "http://127.0.0.1:$moto_port/mixed-version?list-type=2&prefix=apps/mv/test/_assets/index/" \
      | grep -o '<Key>[^<]*</Key>' | sed 's/^<Key>//; s/<\/Key>$//'); do
    case $(s3obj "$key" | head -n 1) in
      "wasmkeep-assets 1") one=$((one + 1)) ;;
      "wasmkeep-assets 2") two=$((two + 1)) ;;
    esac
  done
  echo "$one $two"
}
# Three assets deploys of `static/NAME.js` (#487): immutable with `one`,
# then without the prefix and the same bytes, then other bytes: their
# exit statuses in PN, the third's message in OUT, and the indexes of
# each form after them in PN1 and PN2.
protected_name() { # protected_name STEP NAME
  local forms
  assets_deploy "$1-1" "$2" one 1; PN=$RC
  assets_deploy "$1-2" "$2" one 0; PN="$PN|$RC"
  assets_deploy "$1-3" "$2" two 0; PN="$PN|$RC"
  forms=$(index_forms); PN1=${forms% *}; PN2=${forms#* }
}

# ---------------------------------------------------------------- checks
ctr=0             # the shared durable counter's acknowledged value
declare -A fired  # alarms armed: actor -> fired count expected
published=0       # the room's highest acknowledged number
declare -A sealed # secrets sealed during the run: name -> "value|which CLI"

# Runs a command, keeping what it printed in $run/NAME.txt: its exit
# status in RC, its output on one line in OUT.
run_cli() { # run_cli NAME COMMAND... (its input: the file RUN_STDIN, or none)
  local name=$1; shift
  "$@" > "$run/$name.txt" 2>&1 < "${RUN_STDIN:-/dev/null}"; RC=$?
  OUT=$(tr '\n' ' ' < "$run/$name.txt" | tr -s ' ' | cut -c1-700)
  # A refusal is a message and an exit status, never a crash.
  if grep -q 'panicked at' "$run/$name.txt" || [ "$RC" -ge 126 ]; then
    fail "$name: the command crashed (exit $RC): $OUT"
  fi
}
# Each node's log length in lines, "a:N b:N c:N": taken before a deploy,
# so that `wait_running` reads only what the nodes logged after it.
log_marks() {
  local n out=""
  for n in "${NODES[@]}"; do out="$out $n:$(wc -l < "$run/$n.log" 2>/dev/null || echo 0)"; done
  printf '%s\n' "${out# }"
}
# Waits (SECS at most) until every running node of NODES logged, after the
# line MARKS (from `log_marks`) gives for it, that it runs the deployed
# version VERSION. A node follows a deploy within its check period plus
# the time to prepare the version, which on a loaded host took longer
# than a fixed sleep: checks of what the deploy changes wait for this.
wait_running() { # wait_running VERSION SECS MARKS
  local deadline=$((SECONDS + $2)) n from
  for n in "${NODES[@]}"; do
    kill -0 "${pid[$n]}" 2>/dev/null || continue
    from=$(printf '%s\n' "$3" | tr ' ' '\n' | sed -n "s/^$n://p")
    until tail -n +"$((${from:-0} + 1))" "$run/$n.log" | grep "now running the deployed version version=$1 " >/dev/null; do
      if [ $SECONDS -ge $deadline ]; then
        note "node $n does not run version $1 after $2 s"; return 1
      fi
      sleep 0.5
    done
  done
}
# The app's current version and its manifest format, as "VERSION FORMAT".
current() {
  status_json | jq -r --arg a "$APP" '.apps[] | select(.app == $a) | "\(.version) \(.manifest_format)"' 2>/dev/null
}
# The app's upgrade, as `cluster upgrade status` reads it: "STATE|FLOOR IN FORCE|BLOCKS".
upgrade_state() {
  new cluster upgrade status --bucket "$BUCKET" --app "$APP" --json 2>/dev/null \
    | jq -r '.apps[0] | "\(.state)|\(.floor_in_force)|\(.blocks | join(","))"' 2>/dev/null
}
# The capability words a live node announces.
words() { status_json | jq -r --arg n "$1" '.nodes[] | select(.id == $n and .live) | .words | join(" ")' 2>/dev/null; }

# `cluster status` from both CLIs (the new one alone once the upgrade is
# finalized: the old CLI is then judged in its own step): three live, each
# node serving on the version it runs.
status_clis="new old"
retired_heartbeat_present=0
check_status() {
  local cli out
  for cli in $status_clis; do
    out=$("$cli" cluster status --bucket "$BUCKET" 2>&1 || true)
    printf '%s\n' "$out" > "$run/status-$cli-cli-$step.txt"
    local live who
    who="$( [ "$cli" = new ] && echo "new CLI" || echo "$old_short CLI")"
    live=$(printf '%s\n' "$out" | grep -Eo '^[0-9]+ of [0-9]+ nodes live' || true)
    local expected="3 of 3 nodes live"
    if [ "$cli" = old ] && [ "$old_minor" = 0.11 ] && [ "$retired_heartbeat_present" = 1 ]; then
      expected="3 of 4 nodes live"
    fi
    if [ "$live" = "$expected" ]; then pass "cluster status ($who): $live"
    else fail "cluster status ($who): '${live:-no summary}'"; fi
    for n in "${NODES[@]}"; do
      local line v
      line=$(printf '%s\n' "$out" | awk -v n="$n" '$1 == n')
      # The VERSION column, by the header (live rows only: LIVE is one word).
      v=$(printf '%s\n' "$out" | awk -v n="$n" '
        $1 == "NODE" { for (i = 1; i <= NF; i++) if ($i == "VERSION") col = i }
        col && $1 == n && $2 == "yes" { print $col }')
      local want; if [ "${bin[$n]}" = "$old_bin" ]; then want=$old_label; else want=$new_label; fi
      if [ "$v" = "$want" ] && printf '%s\n' "$line" | grep -q ' serving '; then
        pass "status ($who): $n serving $(label "${bin[$n]}") ($v)"
      else fail "status ($who): $n: '$line' (want serving $want)"; fi
    done
    local warn; warn=$(printf '%s\n' "$out" | grep -i 'warn\|different' | tr '\n' ' ' || true)
    [ -z "$warn" ] || note "status warnings ($who): $warn"
  done
}

check_counter() { # check_counter [ID...]: through these nodes, all without
  local n nodes=("$@")
  [ $# -gt 0 ] || nodes=("${NODES[@]}")
  for n in "${nodes[@]}"; do
    req_retry 20 POST "$n" /actor/t/ctr/durable
    if [ "$RS" = 200 ] && [ "$RB" = $((ctr + 1)) ]; then
      ctr=$RB; pass "counter: POST via $n ($(label "${bin[$n]}")) -> $RB on ${RNODE}"
    elif [ "$RS" = 200 ]; then
      fail "counter: POST via $n answered $RB, expected $((ctr + 1)) (a lost durable write?)"
      ctr=$RB
    else fail "counter: POST via $n: $RS $RB"; fi
  done
  for n in "${nodes[@]}"; do
    req_retry 20 GET "$n" /actor/t/ctr/durable
    if [ "$RS" = 200 ] && [ "$RB" = "$ctr" ]; then pass "counter: GET via $n -> $RB"
    else fail "counter: GET via $n: $RS '$RB', expected $ctr"; fi
  done
}

check_calls() {
  local i j seen_old_new=0 seen_new_old=0
  for n in "${NODES[@]}"; do pin "$n" || true; done
  for i in "${NODES[@]}"; do
    for j in "${NODES[@]}"; do
      [ "$i" != "$j" ] || continue
      req_retry 20 POST "$i" "/actor/t/at-$i/call?to=t/at-$j&path=%2Fdurable"
      local dir; dir="$i($(label "${bin[$i]}")) -> $j($(label "${bin[$j]}"))"
      if [ "$RS" = 200 ] && [[ $RB == 200:* ]] && [ "$RNODE" = "$i" ]; then
        pass "actors.call $dir: $RB"
        [ "${bin[$i]}" = "$old_bin" ] && [ "${bin[$j]}" = "$new_bin" ] && seen_old_new=1
        [ "${bin[$i]}" = "$new_bin" ] && [ "${bin[$j]}" = "$old_bin" ] && seen_new_old=1
      else
        fail "actors.call $dir: $RS '$RB' (caller ran on '${RNODE}')"
      fi
    done
  done
  local olds=0 news=0
  for n in "${NODES[@]}"; do if [ "${bin[$n]}" = "$old_bin" ]; then olds=1; else news=1; fi; done
  if [ $olds = 1 ] && [ $news = 1 ]; then
    if [ $seen_old_new = 1 ]; then pass "actors.call $old_short -> new exercised"; else fail "no successful $old_short -> new call"; fi
    if [ $seen_new_old = 1 ]; then pass "actors.call new -> $old_short exercised"; else fail "no successful new -> $old_short call"; fi
  fi
}

check_secrets() {
  local n
  for n in "${NODES[@]}"; do
    req_retry 20 GET "$n" "/actor/t/at-$n/env?name=MV_SECRET"
    if [ "$RS" = 200 ] && [ "$RB" = "sealed-value wasi=unset" ]; then pass "secret via $n on ${RNODE}"
    else fail "secret via $n on '${RNODE}': $RS '$RB'"; fi
    req_retry 20 GET "$n" "/actor/t/at-$n/env?name=MV_ENV"
    if [ "$RS" = 200 ] && [ "$RB" = "from-env-file wasi=unset" ]; then pass "env file via $n on ${RNODE}"
    else fail "env file via $n on '${RNODE}': $RS '$RB'"; fi
  done
}

check_sealed() { # every secret sealed during the run, on every node
  local n name
  for name in "${!sealed[@]}"; do
    local want=${sealed[$name]%%|*} who=${sealed[$name]#*|}
    for n in "${NODES[@]}"; do
      req_retry 20 GET "$n" "/actor/t/at-$n/env?name=$name"
      if [ "$RS" = 200 ] && [ "$RB" = "$want wasi=unset" ]; then
        pass "$name sealed by the $who CLI, via $n ($(label "${bin[$n]}")) on ${RNODE}"
      else fail "$name sealed by the $who CLI, via $n ($(label "${bin[$n]}")) on '${RNODE}': $RS '$RB'"; fi
    done
  done
}
# A secret for class t sealed by CLI (old or new); read on every node by
# every later check_all.
seal() { # seal CLI NAME VALUE
  local who; if [ "$1" = old ]; then who=$old_short; else who=new; fi
  if printf '%s\n' "$3" | "$1" secrets set --app "$APP" --bucket "$BUCKET" \
    --key "$run/etc/secrets.key" --class t "$2" > "$run/secrets-$2.txt" 2>&1; then
    pass "$who CLI secrets set $2 on a cluster of $(versions)"; sealed[$2]="$3|$who"
  else fail "$who CLI secrets set $2: $(tr '\n' ' ' < "$run/secrets-$2.txt")"; fi
}
# The versions the live nodes run, as "0.8.0, new, new".
versions() { local n vs=(); for n in "${NODES[@]}"; do vs+=("$(label "${bin[$n]}")"); done; local IFS=,; echo "${vs[*]}"; }

# Alarms armed on actors held by each node (moved there, and armed through
# that node, which must answer), one to fire during the next hand-over and
# one after the restart; each must fire exactly once. Every alarm armed is
# read again at the end of the run, for a late second run.
declare -A every_alarm
arm_alarms() { # arm_alarms TAG DELAY_MS
  local n
  for n in "${NODES[@]}"; do
    local a="al-$1-$n"
    pin_actor "$a" "$n" || continue
    req_retry 20 POST "$n" "/actor/t/$a/alarm?in=$2"
    if [ "$RS" = 200 ] && [ "$RNODE" = "$n" ]; then fired[$a]=1; every_alarm[$a]=$n
    else fail "arming $a on $n: $RS $RB (ran on '${RNODE}')"; fi
  done
}
check_alarms() { # check_alarms [WAIT_SECS]
  local a
  for a in "${!fired[@]}"; do
    local deadline=$((SECONDS + ${1:-60})) f="" at=""
    while :; do
      req_retry 20 GET a "/actor/t/$a/fired"; f=$RB
      [ "$f" = "${fired[$a]}" ] && break
      [ $SECONDS -lt $deadline ] || break
      sleep 1
    done
    req_retry 20 GET a "/actor/t/$a/attempts"; at=$RB
    if [ "$f" = "${fired[$a]}" ] && [ "$at" = "${fired[$a]}" ]; then
      pass "alarm $a, armed on ${every_alarm[$a]}, fired once (read on ${RNODE})"
    else fail "alarm $a, armed on ${every_alarm[$a]}: fired '$f', attempts '$at', expected ${fired[$a]}"; fi
    unset "fired[$a]"
  done
}

client_state() { cat "${1:-$run/clients}"/*.json 2>/dev/null | jq -s '.' 2>/dev/null; }
pubs=0            # publishes sent, for their ids (the room dedupes by id)
publish() { # publish K messages, through each node in turn
  local k
  for k in $(seq 1 "$1"); do
    local n=${NODES[$((k % 3))]}
    pubs=$((pubs + 1))
    req_retry 30 GET "$n" "/r6/publish?room=quiet&id=mv-$pubs"
    if [ "$RS" = 200 ] && [[ $RB =~ ^[0-9]+$ ]] && [ "$RB" -gt "$published" ]; then
      published=$RB
    else fail "room publish mv-$pubs via $n: $RS '$RB' (last acknowledged $published)"; fi
  done
}
# What placement did on the new nodes: apart and spread
# wake-ups, and placed wake-ups received (refused ones included).
check_placement() {
  local n
  for n in "${NODES[@]}"; do
    [ "${bin[$n]}" = "$new_bin" ] || continue
    note "node $n placement: $(curl -s "http://127.0.0.1:${mport[$n]}/metrics" \
      | grep -E '^wasmkeep_placement(s_received|_apart|_spread)_total' \
      | sed -E 's/\{tenant="[^"]*",app="[^"]*",?/{/; s/\{\}//' | tr '\n' ' ')"
  done
}
# Spread actors return home (ADR 0040, section 14) on the new nodes: while
# a node of the old release runs beside them, a minor version apart, the
# pass is paused (for versions, or first for a drain or a node not
# serving), so no rebalance move starts. Noted with it: why it is paused,
# the moves so far, and the sockets for an edge nobody held that its home
# (old or new) took, or did not.
declare -A rb_moves # new node -> its rebalance moves when last read while mixed
check_rebalance() {
  local n page old=0 paused why moves total home
  for n in "${NODES[@]}"; do
    [ "${bin[$n]}" = "$new_bin" ] || old=1
  done
  for n in "${NODES[@]}"; do
    [ "${bin[$n]}" = "$new_bin" ] || continue
    page=$(curl -s "http://127.0.0.1:${mport[$n]}/metrics" || true)
    paused=$(printf '%s\n' "$page" | grep -E '^wasmkeep_rebalance_paused\{' \
      | awk '{s+=$2} END {print s+0}' || true)
    why=$(printf '%s\n' "$page" | grep -E '^wasmkeep_rebalance_paused\{.* 1$' \
      | grep -Eo 'reason="[^"]*"' | sed -E 's/reason="([^"]*)"/\1/' | tr '\n' ' ' || true)
    why=${why% }
    moves=$(printf '%s\n' "$page" | grep -E '^wasmkeep_rebalance_moves_total' \
      | sed -E 's/\{tenant="[^"]*",app="[^"]*",?/{/' | tr '\n' ' ' || true)
    total=$(printf '%s\n' "$page" | grep -E '^wasmkeep_rebalance_moves_total' \
      | awk '{s+=$2} END {print s+0}' || true)
    home=$(printf '%s\n' "$page" | grep -E '^wasmkeep_placement_spread_total\{.*outcome="home(_failed)?"' \
      | sed -E 's/\{tenant="[^"]*",app="[^"]*",?/{/' | tr '\n' ' ' || true)
    note "node $n rebalance: paused ${why:-no}; moves ${moves:-none}; cold sockets ${home:-none}"
    if [ "$old" = 1 ] && [ "$gated" = 1 ]; then
      # The version skew is the reason, unless a drain or a node not
      # serving is (those are reported first, and pause it too).
      case "${paused:-0}:$why" in
        0:*) fail "node $n: rebalance not paused while a node of $old_short runs a minor version apart" ;;
        *:versions) pass "node $n: rebalance paused for versions while a node of $old_short runs" ;;
        *:draining|*:not_serving) note "node $n: rebalance paused for $why (before versions)" ;;
        *) fail "node $n: rebalance paused for $why, not versions, while a node of $old_short runs" ;;
      esac
      # No move starts while the versions are mixed: its count stays
      # flat (a node restarted since starts again from 0).
      if [ -n "${rb_moves[$n]:-}" ] && [ "${total:-0}" -gt "${rb_moves[$n]}" ]; then
        fail "node $n: $((total - rb_moves[$n])) rebalance moves while a node of $old_short ran"
      fi
      rb_moves[$n]=${total:-0}
    else
      unset 'rb_moves[$n]'
    fi
  done
}
check_room() { # check_room WHAT: every client holds every acknowledged number
  # Missing: acknowledged numbers a client was never handed, live or by
  # the history.
  local deadline=$((SECONDS + 45)) missing
  while :; do
    missing=$(client_state | jq -r --argjson h "$published" \
      '[.[] | (([range(1; $h + 1)] - .have) as $m | select($m | length > 0) | "\(.id) lacks \($m | .[0:5] | map(tostring) | join(","))")] | join("; ")' \
      || echo "no client state")
    [ -z "$missing" ] && break
    [ $SECONDS -lt $deadline ] || break
    sleep 1
  done
  local count problems
  count=$(client_state | jq length 2>/dev/null || echo 0)
  problems=$(client_state | jq -r '[.[] | .problems[] ] | unique | join("; ")' || true)
  if [ -z "$missing" ] && [ "$count" -gt 0 ]; then pass "room ($1): all $count clients hold 1..$published"
  else fail "room ($1): of 1..$published: ${missing:-no clients}"; fi
  [ -z "$problems" ] || fail "room ($1): $problems"
  note "room clients: $(client_state | jq -c '{epochs: ([.[].epochs[]] | unique), live: ([.[].live] | add), fetched: ([.[].fetched] | add), repeats: ([.[].repeats] | add), fetches: ([.[].fetches] | add), historyRefused: ([.[].historyRefused] | add), historyStartRefused: ([.[].historyStartRefused] | add), reconnects: ([.[].reconnects] | add), closes: ([.[].closes | to_entries[]] | group_by(.key) | map({(.[0].key): (map(.value) | add)}) | add)}' || true)"
}
# Where the room, its pusher and its edges are (#261, #265).
check_apart() {
  local r p e where=""
  r=$(holder room/quiet); p=$(holder pusher/quiet)
  if [ "$r" != - ] && [ "$r" = "$p" ]; then note "room/quiet and pusher/quiet both on $r"
  else note "room/quiet on $r, pusher/quiet on $p"; fi
  req GET a "/r6/map?room=quiet"
  for e in ${RB//,/ }; do where="$where ${e#*/}@$(holder "$e")"; done
  note "room/quiet edges:${where:- none ($RS $RB)}"
}
check_all() {
  check_status
  check_counter
  check_calls
  check_secrets
  check_sealed
  publish 3
  check_room "live"
  check_apart
  check_placement
  check_rebalance
}

# #266: right after a node starts, wake-ups through its peers (fresh actors,
# so placement may send them to the new, empty node) and calls into it.
start_probe() { # start_probe ID
  local n=$1 out=$run/probe-$step.txt
  (
    end=$((SECONDS + 30)); k=0
    while [ $SECONDS -lt $end ]; do
      for m in "${NODES[@]}"; do
        [ "$m" != "$n" ] || continue
        k=$((k + 1))
        code=$(curl -s -m 10 -o "$run/probe-b-$n" -D "$run/probe-h-$n" -w '%{http_code}' -X POST \
          "http://127.0.0.1:${port[$m]}/actor/t/probe-$step-$k/durable" || echo 000)
        if [ "$code" != 200 ]; then
          echo "$(date -u +%T.%3N) via $m: $code $(grep -i '^x-wasmkeep\|^retry' "$run/probe-h-$n" | tr -d '\r' | tr '\n' ' ') $(head -c 120 "$run/probe-b-$n")"
        else
          echo "$(date -u +%T.%3N) via $m: 200 on $(awk -F': ' 'tolower($1)=="x-wasmkeep-node"{print $2}' "$run/probe-h-$n" | tr -d '\r')"
        fi
      done
      sleep 0.2
    done
  ) > "$out" 2>&1 &
  probe_pid=$!
}
end_probe() {
  wait "$probe_pid" 2>/dev/null || true; probe_pid=
  local out=$run/probe-$step.txt bad
  bad=$(grep -v ': 200 on' "$out" || true)
  local total; total=$(wc -l < "$out")
  local placed; placed=$(grep -c ": 200 on $1\$" "$out" || true)
  if [ -z "$bad" ]; then pass "start floor: no client failure: $total wake-ups through peers all 200 ($placed ran on $1)"
  else fail "start floor: $(printf '%s\n' "$bad" | wc -l) of $total wake-ups not 200: $(printf '%s\n' "$bad" | head -5 | tr '\n' '|')"; fi
  # Calls refused on the started node as signed before its start. The
  # floor is the start plus the clock skew nodes allow each other (1 s,
  # not a setting), and peers send a node calls only once its heartbeat
  # is live, many seconds after its start: on one machine's clock, no call
  # normally lands in that window. Counted when it happens (with no client
  # failure, above, it is the floor working); a note when it does not.
  local floor; floor=$(metric "$1" wasmkeep_signatures_before_start_total)
  if [ "$floor" -gt 0 ]; then
    if [ -z "$bad" ]; then pass "start floor: $floor calls refused on $1 for their date, none seen by a client"
    else fail "start floor: $floor calls refused on $1 for their date, and clients saw failures (above)"; fi
  else
    note "start floor (observational): 0 calls refused on $1 for their date; the window (its start plus 1 s of skew) closes before peers call it"
  fi
}

# Publishes through the other nodes, one a second, while node N is
# drained, stopped and started again: the clients connected through N are
# away for some of them and must catch up. Only acknowledged numbers count.
bg_pub_start() { # bg_pub_start ID
  local n=$1 out=$run/bg-$step.txt
  # Its request and its sleep run as a child it waits for, so a SIGTERM is
  # handled at once: it ends that child and reaps it before it exits. The
  # request's status goes to a file: its answer is printed once it ended.
  (
    k=0; child=
    trap '[ -z "$child" ] || { kill "$child" 2>/dev/null || true; wait "$child" 2>/dev/null || true; }; exit 0' TERM
    while :; do
      for m in "${NODES[@]}"; do
        [ "$m" != "$n" ] || continue
        k=$((k + 1))
        : > "$run/bg-code"
        curl -s -m 10 -o "$run/bg-body" -w '%{http_code}' \
          "http://127.0.0.1:${port[$m]}/r6/publish?room=quiet&id=bg-$step-$k" > "$run/bg-code" 2>/dev/null &
        child=$!; wait "$child" || echo 000 > "$run/bg-code"
        echo "$(cat "$run/bg-code") $(head -c 60 "$run/bg-body" 2>/dev/null | tr '\n' ' ')"
        sleep 0.5 &
        child=$!; wait "$child" || true
      done
    done
  ) > "$out" 2>&1 &
  bg_pid=$!
}
bg_pub_stop() {
  # Neither may end the script: the publisher was killed (143), or is gone.
  kill "$bg_pid" 2>/dev/null || true; wait "$bg_pid" 2>/dev/null || true; bg_pid=
  local out=$run/bg-$step.txt acked max
  acked=$(awk '$1 == 200 && $2 ~ /^[0-9]+$/' "$out" | wc -l)
  max=$(awk '$1 == 200 && $2 ~ /^[0-9]+$/ { if ($2 > m) m = $2 } END { print m + 0 }' "$out")
  [ "$max" -le "$published" ] || published=$max
  note "publishes during the step: $acked acknowledged, others $(awk '$1 != 200 { print $1 }' "$out" | sort | uniq -c | tr -s ' ' | tr '\n' ' ')(highest $max)"
}

# Drain, stop, swap, start, ready, undrain, status.
# Writes to six actors of the peer-held class, each by a loop of its own
# (one write, at most 3 s, then 1 s), through a node other than ID, from
# before ID drains until it serves again: their tenures stay resident (an
# idle one is released after 15 s, and its next tenure would name a
# witness that is there), so those held on another node that name ID lose
# their witness under writes and see it return. Answers are not judged
# here (a hand-over answers 503): what a tenure went through is read from
# its record, before and after ([`held_tenure`]).
held_prefix=roll
held_writers=()
held_writes_start() { # held_writes_start ID
  local n via="" prefix=$held_prefix k
  for n in "${NODES[@]}"; do [ "$n" = "$1" ] || { via=$n; break; }; done
  for k in 1 2 3 4 5 6; do
    # Its request or its sleep runs as a child it waits for, so a SIGTERM
    # is handled at once: the loop ends that child and reaps it before it
    # exits, and nothing of it outlives the stop.
    ( child=
      trap '[ -z "$child" ] || { kill "$child" 2>/dev/null || true; wait "$child" 2>/dev/null || true; }; exit 0' TERM
      while :; do
        curl -s -m 3 -o /dev/null -X POST "http://127.0.0.1:${port[$via]}/actor/t/$prefix-$k/durable" &
        child=$!; wait "$child" || true
        sleep 1 &
        child=$!; wait "$child" || true
      done ) &
    held_writers+=($!); held_writer="${held_writers[*]}"
  done
}
# Each loop, which ends and reaps the request or sleep it is in.
held_writes_stop() {
  local p
  for p in "${held_writers[@]}"; do kill "$p" 2>/dev/null || true; done
  for p in "${held_writers[@]}"; do wait "$p" 2>/dev/null || true; done
  held_writers=(); held_writer=
}
# The record of t/NAME while it is held, whatever it names: "HOLDER
# GENERATION WITNESS", the witness `-` for none.
held_record() { # held_record NAME
  s3obj "state/$APP/owners/t/$1" | awk '
    NR == 2 { holder = $1 } NR == 3 { generation = $1 }
    $1 == "witness" && $2 != "-" { witness = $2 }
    END { if (holder != "" && holder != "-") print holder, generation, (witness == "" ? "-" : witness) }'
}
# A tenure of the peer-held class as its record says: "HOLDER GENERATION
# WITNESS" of t/NAME, or nothing if it is not held or names no witness.
held_tenure() { # held_tenure NAME
  s3obj "state/$APP/owners/t/$1" | awk '
    NR == 1 && $0 != "wasmkeep-owner 3" { exit }
    NR == 2 { holder = $1 } NR == 3 { generation = $1 }
    $1 == "witness" && $2 != "-" { witness = $2 }
    END { if (holder != "" && holder != "-" && witness != "") print holder, generation, witness }'
}
# The tenures of the six actors that name ID as their witness and are
# held on another node: "NAME HOLDER GENERATION" lines.
held_naming() { # held_naming ID
  local k t
  for k in 1 2 3 4 5 6; do
    t=$(held_tenure "$held_prefix-$k")
    [ -z "$t" ] || { set -- "$1" $t; [ "$4" != "$1" ] || [ "$2" = "$1" ] || echo "$held_prefix-$k $2 $3"; }
  done
}
# How many tenures held on a node of the new release kept their holder and
# generation through a swap of the node they named as witness, so far: what
# the zero counters before the finalize are worth.
held_survived=0
held_survivors=""
# The second writes of a record that landed and the levels resumed, as
# node ID counts them.
levels_back() { # levels_back ID
  echo $(( $(metric "$1" wasmkeep_witness_rewrites_total 'outcome="written"') + $(metric "$1" wasmkeep_witness_resumes_total) ))
}
swap() { # swap ID BINARY
  local n=$1 b=$2 from; from=$(label "${bin[$n]}")
  log "---- step $step: node $n $from -> $(label "$b")"
  arm_alarms "$step-after" 45000
  arm_alarms "$step-handover" 6000
  bg_pub_start "$n"
  local tracked="" name holder generation now keeper="" k
  if held_early; then
    # Held, before the drain, by a node of the new release that stays up,
    # if there is one (each then names one of the two others as witness:
    # this node, for about half of them), and written to throughout.
    for k in "${NODES[@]}"; do
      [ "$k" = "$n" ] || [ "${bin[$k]}" != "$new_bin" ] || { keeper=$k; break; }
    done
    for name in 1 2 3 4 5 6; do
      [ -z "$keeper" ] || pin_actor "$held_prefix-$name" "$keeper" || true
      req_retry 10 POST "${keeper:-$n}" "/actor/t/$held_prefix-$name/durable"
    done
    held_writes_start "$n"
    tracked=$(held_naming "$n")
  fi
  if ! new cluster drain "$n" --bucket "$BUCKET" >/dev/null; then fail "drain $n refused"; fi
  wait_state "$n" drained 90 || true
  stop_node "$n"
  # Withdrawn before the start (--force: no live node has the id), so the
  # new process takes actors, and placed wake-ups, from its first heartbeat.
  new cluster undrain "$n" --bucket "$BUCKET" --force >/dev/null 2>&1 || fail "undrain $n refused"
  local t0=$SECONDS
  start_node "$n" "$b"
  until (exec 3<>"/dev/tcp/127.0.0.1/${port[$n]}") 2>/dev/null; do
    kill -0 "${pid[$n]}" 2>/dev/null || break; sleep 0.1
  done
  start_probe "$n"
  if wait_ready "$n" 90; then pass "node $n ($(label "$b")) ready $((SECONDS - t0))s after its start"
  else end_probe "$n"; bg_pub_stop; held_writes_stop; return 1; fi
  wait_state "$n" serving 60 || true
  end_probe "$n"
  bg_pub_stop
  if held_early; then
    # Read while the writers still run: the same holder at the same
    # generation is the same tenure, which lost its witness and saw it back.
    while read -r name holder generation; do
      [ -n "$name" ] || continue
      now=$(held_tenure "$name")
      if [ "${now% *}" = "$holder $generation" ] && [ "${bin[$holder]}" = "$new_bin" ]; then
        held_survived=$((held_survived + 1)); held_survivors="$held_survivors t/$name@$generation on $holder (witness $n)"
      fi
    done <<< "$tracked"
    note "tenures naming $n as witness through its swap: ${tracked:-none}; kept by a node of the new release so far: $held_survived"
    held_writes_stop
  fi
  check_all
  check_alarms
  retries
}

# ---------------------------------------------------------------- the four paths
# A check that is a gate when GATE is 1 (PASS or FAIL) and a control
# otherwise (a NOTE either way).
verdict() { # verdict GATE OK MESSAGE
  if [ "$1" = 1 ]; then if [ "$2" = 1 ]; then pass "$3"; else fail "$3"; fi
  else note "control ($( [ "$2" = 1 ] && echo met || echo not met )): $3"; fi
}
# Waits until neither ACTOR... is held (out of memory, its hold released):
# 0 when so within SECS, else 1, with the holders in HELD.
released() { # released SECS ACTOR...
  local deadline=$((SECONDS + $1)) a h; shift
  while :; do
    HELD=""
    for a in "$@"; do h=$(holder "$a"); [ "$h" = - ] || HELD="$HELD $a@$h"; done
    [ -z "$HELD" ] && return 0
    [ $SECONDS -lt $deadline ] || return 1
    sleep 2
  done
}

# The stored idle position. The room `small` keeps the pusher's default
# idle period: once a burst is delivered its pusher keeps one alarm 5 s
# later, then one a minute out while its group holds sockets. In between,
# with nothing published, the room and the pusher leave memory after the
# nodes' --idle-timeout-secs and release their holds. The first publish
# then wakes both cold, and the pusher hands its edges the position it
# stored: no client fetches the history. Three clients, one through each
# node, in $run/clients-small.
small_published=0
small_publish() { # small_publish ID
  pubs=$((pubs + 1))
  req_retry 30 GET "$1" "/r6/publish?room=small&id=sm-$pubs"
  if [ "$RS" = 200 ] && [[ $RB =~ ^[0-9]+$ ]] && [ "$RB" -gt "$small_published" ]; then small_published=$RB
  else fail "room small: publish via $1: $RS '$RB' (last acknowledged $small_published)"; fi
}
small_missing() { # what the clients of `small` lack of 1..N, after at most 30 s
  local deadline=$((SECONDS + 30)) missing
  while :; do
    missing=$(client_state "$run/clients-small" | jq -r --argjson h "$small_published" \
      '[.[] | (([range(1; $h + 1)] - .have) as $m | select($m | length > 0) | "\(.id) lacks \($m | .[0:5] | map(tostring) | join(","))")] | join("; ")' \
      || echo "no client state")
    [ -z "$missing" ] && break
    [ $SECONDS -lt $deadline ] || break
    sleep 1
  done
  printf '%s' "$missing"
}
small_fetches() { client_state "$run/clients-small" | jq '[.[] | .fetches] | add // 0' 2>/dev/null || echo 0; }
idle_check() { # idle_check GATE WHAT
  local gate=$1 what=$2 t0 missing before after count
  small_publish a; small_publish b; small_publish c
  missing=$(small_missing)
  if [ -n "$missing" ]; then verdict "$gate" 0 "idle position ($what): the burst before the quiet spell: $missing"; return; fi
  t0=$SECONDS
  if ! released 150 room/small pusher/small; then
    verdict "$gate" 0 "idle position ($what): still held after $((SECONDS - t0)) s with nothing published:$HELD"
    return
  fi
  note "idle position ($what): room/small and pusher/small out of memory $((SECONDS - t0)) s after the burst"
  sleep 2 # one more save of every client's state
  before=$(small_fetches)
  small_publish b
  missing=$(small_missing)
  sleep 2
  after=$(small_fetches)
  count=$(client_state "$run/clients-small" | jq length 2>/dev/null || echo 0)
  if [ -z "$missing" ] && [ "$count" -gt 0 ] && [ "$after" = "$before" ]; then
    verdict "$gate" 1 "idle position ($what): the first publish after both left memory ($small_published) reached all $count clients with 0 history fetches"
  else
    verdict "$gate" 0 "idle position ($what): the first publish after both left memory ($small_published): $((after - before)) history fetches; ${missing:-every client holds 1..$small_published}"
  fi
}

# Kept apart, sent on: room/big woken on R by a call from R's front, then
# its pusher woken the same way on R. R holds the room, so it sends the
# pusher's wake-up to a peer, which runs it.
apart_sent() { # apart_sent R
  local r=$1 before after h p rs rb
  if ! released 90 room/big pusher/big; then fail "apart, sent on: room/big or pusher/big still held:$HELD"; return; fi
  req_retry 20 GET "$r" "/r6/history?room=big&n=0"
  h=$(holder room/big)
  if [ "$h" != "$r" ]; then fail "apart, sent on: room/big woke on '$h', not $r ($RS '$RB')"; return; fi
  before=$(metric "$r" wasmkeep_placement_apart_total 'outcome="sent"')
  req_retry 20 GET "$r" "/r6/warm-pusher?room=big"; rs=$RS; rb=$RB
  after=$(metric "$r" wasmkeep_placement_apart_total 'outcome="sent"')
  p=$(holder pusher/big)
  if [ "$rs" = 200 ] && [ "$after" -gt "$before" ] && [ "$p" != - ] && [ "$p" != "$r" ]; then
    pass "apart, sent on: pusher/big woken on $r ($(label "${bin[$r]}")), which holds its room, ran on $p ($(label "${bin[$p]:-}")); sent $before -> $after"
  else
    fail "apart, sent on: warm-pusher via $r ($(label "${bin[$r]}")): $rs '$rb'; pusher/big on '$p'; $r's sent $before -> $after"
  fi
}

# Kept apart, the refusal read: pusher/legacy's wake-up, a request from
# outside through node b, past placement's floor, placed on R, which
# holds room/legacy: R refuses it with the apart reason, and b, of the
# other version, runs it here (the pusher's guest answers 403 to a caller
# from outside). b's fill comes from calls of t/at-b, which are never
# placed, so no peer is marked as having just taken one. Placement picks
# the lighter of b's peers: when that is not R, the attempt is noted and
# made again (the peer that took it is then left out for a few periods).
# With THIRD, b's other peer is asked to drain first, and undrained after:
# a node asked to drain is no placement target, so R is b's only one. The
# lighter peer otherwise takes the wake-up every time (a new node beside
# the old R holding room/legacy). The actors THIRD held stay where the
# drain put them for the steps after (no rebalance while versions mix).
apart_refused() { # apart_refused R [THIRD]
  local r=$1 third=${2:-} x=b
  if [ "$(label "${bin[$r]}")" = "$(label "${bin[$x]}")" ]; then fail "apart, refusal: $x and $r run one version"; return; fi
  pin b || return
  if [ -n "$third" ]; then
    if ! new cluster drain "$third" --bucket "$BUCKET" >/dev/null; then fail "apart, refusal: drain $third refused"; return; fi
    if ! wait_state "$third" drained 90; then
      new cluster undrain "$third" --bucket "$BUCKET" >/dev/null 2>&1 || true
      wait_state "$third" serving 60 || true
      return
    fi
    note "apart, refusal: $third drained, so that b places on $r alone"
  fi
  apart_refused_attempts "$r" "$x"
  if [ -n "$third" ]; then
    new cluster undrain "$third" --bucket "$BUCKET" >/dev/null 2>&1 || fail "undrain $third refused"
    wait_state "$third" serving 60 || true
  fi
}
apart_refused_attempts() { # apart_refused_attempts R X
  local r=$1 x=$2 attempt before after h p resident got=""
  for attempt in 1 2 3 4 5 6; do
    if ! released 90 room/legacy pusher/legacy; then fail "apart, refusal: room/legacy or pusher/legacy still held:$HELD"; return; fi
    req_retry 20 GET "$r" "/r6/history?room=legacy&n=0"
    h=$(holder room/legacy)
    if [ "$h" != "$r" ]; then note "apart, refusal (attempt $attempt): room/legacy woke on '$h', not $r"; continue; fi
    seq 1 70 | xargs -P 8 -I{} curl -s -m 20 -o /dev/null -X POST \
      "http://127.0.0.1:${port[$x]}/actor/t/at-b/call?to=t/fill-$step-$attempt-{}&path=%2Ffired"
    resident=$(metric "$x" wasmkeep_actors_resident)
    before=$(metric "$r" wasmkeep_placements_received_total 'outcome="apart"')
    req GET "$x" /actor/pusher/legacy/outside
    after=$(metric "$r" wasmkeep_placements_received_total 'outcome="apart"')
    p=$(holder pusher/legacy)
    got="$RS from '${RNODE}', pusher/legacy on '$p', $x resident $resident, $r's apart refusals $before -> $after"
    if [ "$after" -gt "$before" ] && [ "$RNODE" = "$x" ] && [ "$RS" -lt 500 ] && [ "$p" = "$x" ]; then
      pass "apart, refusal: placed on $r ($(label "${bin[$r]}")), refused as apart, read and run by $x ($(label "${bin[$x]}")): $got"
      return
    fi
    note "apart, refusal (attempt $attempt): not refused by $r: $got"
  done
  fail "apart, refusal: no wake-up of pusher/legacy placed on $r in 6 attempts (last: $got)"
}

# A node of this checkout holding room/quiet drained, with every client
# connected and publishes through the other nodes; then undrained.
drain_room() { # drain_room ID
  local n=$1 h p deadline
  log "---- step $step: node $n ($(label "${bin[$n]}")) drained holding room/quiet"
  # Its pusher elsewhere first, so the room may stay with n.
  p=$(holder pusher/quiet)
  if [ "$p" = "$n" ]; then
    local other; for other in "${NODES[@]}"; do [ "$other" = "$n" ] || break; done
    new actor move --app "$APP" --bucket "$BUCKET" pusher/quiet --to "$other" >/dev/null 2>&1 || true
    sleep 3
  fi
  new actor move --app "$APP" --bucket "$BUCKET" room/quiet --to "$n" >/dev/null 2>&1 || true
  deadline=$((SECONDS + 40))
  while h=$(holder room/quiet); [ "$h" != "$n" ] && [ $SECONDS -lt $deadline ]; do
    publish 1 # an event, so that the room wakes where the move asks
    sleep 1
  done
  if [ "$h" != "$n" ]; then fail "drain with the room: room/quiet on '$h' after a move to $n"; return; fi
  pass "drain with the room: room/quiet on $n (pusher/quiet on $(holder pusher/quiet))"
  bg_pub_start "$n"
  if ! new cluster drain "$n" --bucket "$BUCKET" >/dev/null; then fail "drain $n refused"; fi
  wait_state "$n" drained 90 || true
  h=$(holder room/quiet)
  if [ "$h" != "$n" ] && [ "$h" != - ]; then pass "drain with the room: room/quiet handed to $h ($(label "${bin[$h]:-}"))"
  else fail "drain with the room: room/quiet on '$h' once $n is drained"; fi
  sleep 5 # publishes while drained
  new cluster undrain "$n" --bucket "$BUCKET" >/dev/null 2>&1 || fail "undrain $n refused"
  wait_state "$n" serving 60 || true
  bg_pub_stop
  publish 3
  check_room "after $n drained holding the room"
  retries
}

# ---------------------------------------------------------------- the gate
# The app as a project file, the whole of it as the last deploy with flags
# left it (the file is the whole truth: a class or a rule it does not name
# is removed), without the keys, or with them: `fan` kept apart from
# `feed`, and `leaf` spread. With the keys the version is manifest format
# 8, the first format behind the upgrade floor (ADR 0043, section 2).
project_file() { # project_file DIR KEYS (0 or 1) [HELD (0 or 1)] [CONNECTION (0, 1, redis, mysql, nats, pgtx, pooltotal or allowconnection)]
  local apart="" spread="" held="" connection=""
  [ "$2" = 0 ] || { apart='apart-from = "feed"'; spread='spread = true'; }
  [ "${3:-0}" = 0 ] || held='writes = "peer-held"'
  case ${4:-0} in
    0) ;;
    redis) connection=$'[connections.cache]\nkind = "redis"\nclasses = ["t"]' ;;
    mysql) connection=$'[connections.orders]\nkind = "mysql"\nclasses = ["t"]' ;;
    nats) connection=$'[connections.events]\nkind = "nats"\nclasses = ["t"]' ;;
    pgtx) connection=$'[connections.main]\nkind = "postgres"\nclasses = ["t"]\ntransaction-timeout-ms = 2000' ;;
    pooltotal) connection=$'[connections.main]\nkind = "postgres"\nclasses = ["t"]\npool-total = 8' ;;
    allowconnection) connection=$'[connections.main]\nkind = "postgres"\nclasses = ["t"]\nallow-connection = ["10.0.1.0/24"]' ;;
    *) connection=$'[connections.main]\nkind = "postgres"\nclasses = ["t"]' ;;
  esac
  ! held_early || held='writes = "peer-held"'
  mkdir -p "$1"
  cat > "$1/wasmkeep.toml" <<EOF
[app]
tenant = "${APP%/*}"
name = "${APP#*/}"

[front]
component = "$old_front"

[classes.t]
component = "$test_actor"
access = "open"
config = "$run/etc/t.config"
$held

[classes.feed]
component = "$test_actor"
access = "open"

[classes.fan]
component = "$test_actor"
access = "open"
$apart

[classes.leaf]
component = "$test_actor"
access = "open"
$spread

[classes.room]
component = "$new_room"

[classes.pusher]
component = "$new_room"
access = "open"
writes = "batched"

[classes.edge]
component = "$new_room"

[classes.directory]
component = "$new_room"

[classes.relay]
component = "$new_room"

$connection
EOF
}
# A deploy of the file with the keys, which must be refused and change
# nothing: its message in OUT.
gated_refused() { # gated_refused NAME
  local before after
  before=$(current)
  run_cli "$1" new deploy --project "$run/project/keys" --bucket "$BUCKET" --yes
  after=$(current)
  if [ "$RC" != 0 ] && [ -n "$before" ] && [ "$after" = "$before" ]; then
    pass "a deploy with apart-from and spread is refused on a cluster of $(versions), nothing deployed: $OUT"
  else
    fail "a deploy with apart-from and spread on a cluster of $(versions): exit $RC, current '$before' -> '$after': $OUT"
  fi
}
# A deploy of the file with `writes = "peer-held"` on the counter's class
# (manifest 9, ADR 0046), which must be refused and change nothing: its
# message in OUT.
held_refused() { # held_refused NAME
  local before after
  before=$(current)
  run_cli "$1" new deploy --project "$run/project/held" --bucket "$BUCKET" --yes
  after=$(current)
  if [ "$RC" != 0 ] && [ -n "$before" ] && [ "$after" = "$before" ]; then
    pass "a deploy with writes = \"peer-held\" is refused on a cluster of $(versions), nothing deployed: $OUT"
  else
    fail "a deploy with writes = \"peer-held\" on a cluster of $(versions): exit $RC, current '$before' -> '$after': $OUT"
  fi
}
# A deploy of the file with a connection (manifest 10, ADR 0032), which
# must be refused and change nothing: its message in OUT.
connection_refused() { # connection_refused NAME
  local before after
  before=$(current)
  run_cli "$1" new deploy --project "$run/project/connection" --bucket "$BUCKET" --yes
  after=$(current)
  if [ "$RC" != 0 ] && [ -n "$before" ] && [ "$after" = "$before" ]; then
    pass "a deploy with [connections] is refused on a cluster of $(versions), nothing deployed: $OUT"
  else
    fail "a deploy with [connections] on a cluster of $(versions): exit $RC, current '$before' -> '$after': $OUT"
  fi
}
# A deploy of the file with a Redis connection (ADR 0032, section 4), which
# must be refused and change nothing: its message in OUT.
redis_refused() { # redis_refused NAME
  local before after
  before=$(current)
  run_cli "$1" new deploy --project "$run/project/redis" --bucket "$BUCKET" --yes
  after=$(current)
  if [ "$RC" != 0 ] && [ -n "$before" ] && [ "$after" = "$before" ]; then
    pass "a deploy with a redis connection is refused on a cluster of $(versions), nothing deployed: $OUT"
  else
    fail "a deploy with a redis connection on a cluster of $(versions): exit $RC, current '$before' -> '$after': $OUT"
  fi
}
# A deploy of the file with a MySQL connection (ADR 0032, section 4), which
# must be refused and change nothing: its message in OUT.
mysql_refused() { # mysql_refused NAME
  local before after
  before=$(current)
  run_cli "$1" new deploy --project "$run/project/mysql" --bucket "$BUCKET" --yes
  after=$(current)
  if [ "$RC" != 0 ] && [ -n "$before" ] && [ "$after" = "$before" ]; then
    pass "a deploy with a mysql connection is refused on a cluster of $(versions), nothing deployed: $OUT"
  else
    fail "a deploy with a mysql connection on a cluster of $(versions): exit $RC, current '$before' -> '$after': $OUT"
  fi
}
# A deploy of the file with a NATS connection (ADR 0032, section 4), which
# must be refused and change nothing: its message in OUT.
nats_refused() { # nats_refused NAME
  local before after
  before=$(current)
  run_cli "$1" new deploy --project "$run/project/nats" --bucket "$BUCKET" --yes
  after=$(current)
  if [ "$RC" != 0 ] && [ -n "$before" ] && [ "$after" = "$before" ]; then
    pass "a deploy with a nats connection is refused on a cluster of $(versions), nothing deployed: $OUT"
  else
    fail "a deploy with a nats connection on a cluster of $(versions): exit $RC, current '$before' -> '$after': $OUT"
  fi
}
# A deploy of the file with a postgres connection whose `pool-total` is
# set (ADR 0055, section 10), which must be refused and change nothing:
# its message in OUT.
pooltotal_refused() { # pooltotal_refused NAME
  local before after
  before=$(current)
  run_cli "$1" new deploy --project "$run/project/pooltotal" --bucket "$BUCKET" --yes
  after=$(current)
  if [ "$RC" != 0 ] && [ -n "$before" ] && [ "$after" = "$before" ]; then
    pass "a deploy with pool-total is refused on a cluster of $(versions), nothing deployed: $OUT"
  else
    fail "a deploy with pool-total on a cluster of $(versions): exit $RC, current '$before' -> '$after': $OUT"
  fi
}
# A deploy of the file with a postgres connection whose `allow-connection` is
# set (ADR 0032, amendment of 2026-12-15), which must be refused and
# change nothing: its message in OUT.
allowconnection_refused() { # allowconnection_refused NAME
  local before after
  before=$(current)
  run_cli "$1" new deploy --project "$run/project/allowconnection" --bucket "$BUCKET" --yes
  after=$(current)
  if [ "$RC" != 0 ] && [ -n "$before" ] && [ "$after" = "$before" ]; then
    pass "a deploy with allow-connection is refused on a cluster of $(versions), nothing deployed: $OUT"
  else
    fail "a deploy with allow-connection on a cluster of $(versions): exit $RC, current '$before' -> '$after': $OUT"
  fi
}
# The claims of the app's binding `main`, one per live node (`null` for a
# node that shows none), from `cluster status --json`.
pool_claims() {
  status_json | jq -r --arg a "$APP" \
    '[.apps[] | select(.app == $a) | .pool_totals[] | select(.binding == "main") | .claims[] | tostring] | join(" ")' \
    2>/dev/null
}
# A deploy of the file with a postgres connection whose
# `transaction-timeout-ms` is set (ADR 0032, section 6), which must be
# refused and change nothing: its message in OUT.
pgtx_refused() { # pgtx_refused NAME
  local before after
  before=$(current)
  run_cli "$1" new deploy --project "$run/project/pgtx" --bucket "$BUCKET" --yes
  after=$(current)
  if [ "$RC" != 0 ] && [ -n "$before" ] && [ "$after" = "$before" ]; then
    pass "a deploy with transaction-timeout-ms is refused on a cluster of $(versions), nothing deployed: $OUT"
  else
    fail "a deploy with transaction-timeout-ms on a cluster of $(versions): exit $RC, current '$before' -> '$after': $OUT"
  fi
}
# A `secrets set --connection` (the `_connection` scope, ADR 0032), which
# must be refused and seal nothing: its message in OUT.
connection_secret_refused() { # connection_secret_refused NAME
  printf 'postgres://mv:mv-secret@127.0.0.1:5432/mv?sslmode=disable\n' > "$run/connection.in"
  RUN_STDIN="$run/connection.in" run_cli "$1" new secrets set --app "$APP" --bucket "$BUCKET" \
    --key "$run/etc/secrets.key" --connection main
  if [ "$RC" != 0 ]; then pass "secrets set --connection is refused on a cluster of $(versions): $OUT"
  else fail "secrets set --connection was accepted on a cluster of $(versions): $OUT"; fi
  case $OUT in *mv-secret*) fail "the refusal of secrets set --connection shows the URL's password" ;; esac
}
# A `secrets set --connection` whose URL lists two hosts (ADR 0032,
# amendment of 2026-12-12): RC and OUT for the caller to judge; the URL's
# password is never shown.
hosts_secret_set() { # hosts_secret_set NAME
  printf 'postgres://mv:mv-secret@127.0.0.1:5432,127.0.0.2:5432/mv?sslmode=disable\n' > "$run/hosts.in"
  RUN_STDIN="$run/hosts.in" run_cli "$1" new secrets set --app "$APP" --bucket "$BUCKET" \
    --key "$run/etc/secrets.key" --connection hosts
  case $OUT in *mv-secret*) fail "secrets set with several hosts shows the URL's password" ;; esac
}
# The refusal of a connection before the finalize, with every node new:
# the floor and `finalize` with the connector, the release that carries it
# without.
connection_unfinalized_ok() { # connection_unfinalized_ok WHAT
  if [ "$connector" = enabled ]; then
    if [[ $OUT == *"upgrade floor at $new_minor, and it is $old_minor"* ]] && [[ $OUT == *"cluster upgrade finalize"* ]]; then
      pass "with every node new the $1 refusal names the floor ($old_minor) and \`cluster upgrade finalize\`"
    else fail "with every node new the $1 refusal does not name the floor $old_minor and finalize: $OUT"; fi
  elif [[ $OUT == *"does not carry connections"* ]] && [[ $OUT == *"arrive with WasmKeep"* ]]; then
    pass "connector absent: with every node new the $1 refusal names the release that carries it"
  else fail "connector absent: the $1 refusal does not name the release that carries it: $OUT"; fi
}
# Only strict writes so far (ADR 0046): no ownership record of the counter
# class names a witness, nor carries one (version 3), so a node of the old
# release meets none.
strict_only() { # strict_only WHEN
  local key head bad="" n=0
  for key in $(s3 "?list-type=2&prefix=state/$APP/owners/t/" 2>/dev/null \
    | grep -o '<Key>[^<]*</Key>' | sed 's/<Key>\(.*\)<\/Key>/\1/'); do
    n=$((n + 1))
    head=$(s3obj "$key" | head -1)
    [ "$head" != "wasmkeep-owner 3" ] || bad="$bad ${key##*/}"
  done
  if [ "$n" -gt 0 ] && [ -z "$bad" ]; then pass "only strict writes $1: none of the $n ownership records of class t listed (a listing's first page) names a witness"
  else fail "ownership records of class t $1: $n read, version 3 (a witness) in:${bad:- none}"; fi
}
# No record rewritten by its holder so far (ADR 0046): below a floor of
# 0.13 a new node holds its tenures as the old release does. Its counters
# of second writes (every why and outcome) and of resumed levels are at
# zero; a node of the old release serves neither, which reads as zero.
# The counters prove something only if a tenure could have moved them:
# one held on a node of the new release, the same holder at the same
# generation before and after a swap of the node its record names as
# witness, written to throughout (`swap` counts them). Without one this
# fails rather than pass empty.
no_second_write() { # no_second_write WHEN [NEEDS (1: a tenure must have been through it)]
  local n rewrites resumes bad=""
  for n in "${NODES[@]}"; do
    rewrites=$(metric "$n" wasmkeep_witness_rewrites_total)
    resumes=$(metric "$n" wasmkeep_witness_resumes_total)
    [ "$rewrites" = 0 ] && [ "$resumes" = 0 ] || bad="$bad $n:$rewrites/$resumes"
  done
  if [ -n "$bad" ]; then fail "a holder wrote its record again, or resumed its level, $1 (node:rewrites/resumes):$bad"
  elif [ "$held_survived" = 0 ] && [ "${2:-1}" = 0 ]; then note "no record rewritten by its holder $1: the counters are at zero, and no tenure held on a node of the new release has been through a swap of its witness yet"
  elif [ "$held_survived" = 0 ]; then fail "no record rewritten by its holder $1: not shown, no tenure held on a node of the new release kept its holder and generation through a swap of the node it names as witness"
  else pass "no record rewritten by its holder $1: every node's counters of second writes and of resumed levels are at zero, and $held_survived tenures held on a new node went through a swap of their witness under writes:$held_survivors"; fi
}
# feed/NAME then fan/NAME, each woken by a request through node R: where
# each ran, in FEED_ON and FAN_ON.
pair_wake() { # pair_wake NAME R
  req_retry 20 GET "$2" "/actor/feed/$1/fired"; FEED_ON=$RNODE
  req_retry 20 GET "$2" "/actor/fan/$1/fired"; FAN_ON=$RNODE
}

# ---------------------------------------------------------------- tracing
# A W3C `traceparent` a client sends for a new trace: TP, its trace id in
# TID and its parent id in TSPAN.
traceparent() { # traceparent FLAGS (01: asks to be sampled)
  TID=$(head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n')
  TSPAN=$(head -c 8 /dev/urandom | od -An -tx1 | tr -d ' \n')
  TP="00-$TID-$TSPAN-$1"
}
# Whether node N exported a span of trace ID: a span carries its trace id
# as 16 raw bytes, and the collector keeps each export in hex.
exported() { grep -q "$2" "$run/otlp/$1.hex" 2>/dev/null; }
wait_exported() { # wait_exported N ID SECS
  local deadline=$((SECONDS + $3))
  until exported "$1" "$2"; do
    [ $SECONDS -lt $deadline ] || return 1
    sleep 0.5
  done
}
# The `traceparent` the guest of t/ACTOR received, asked through node N
# with the client's TP: in RB, the node that ran it in RNODE.
header_seen() { # header_seen N ACTOR
  req_retry 20 GET "$1" "/actor/t/$2/header?name=traceparent" -H "traceparent: $TP"
}

# ---------------------------------------------------------------- incarnations
# The header NAME that test-actor t/TO sees on a call from t/FROM, asked
# through node N: in RB as `200:VALUE`, `200:none` without one.
incarnation_seen() { # incarnation_seen N FROM TO NAME
  req_retry 20 POST "$1" "/actor/t/$2/call?to=t/$3&path=%2Fheader%3Fname%3D$4"
}
# The restore requests of test-actor NAME: their keys, outcomes included.
restore_keys() { # restore_keys NAME
  local hex; hex=$(printf %s "$1" | od -An -tx1 | tr -d ' \n')
  curl -sf "http://127.0.0.1:$moto_port/mixed-version?list-type=2&prefix=state/mv/test/restores/t/$hex/" \
    | grep -o '<Key>[^<]*</Key>' | sed 's/<Key>//; s/<\/Key>$//' | sort
}
# The last transaction of test-actor NAME in the bucket.
head_txid() { # head_txid NAME
  local last
  last=$(bucket_keys "state/mv/test/actors/t/$1/" | tr ' ' '\n' \
    | sed -nE 's,.*/(wal|snapshot)/([0-9a-f]{16})-.*,\2,p' | sort | tail -n 1)
  echo $((16#${last:-0}))
}
uncounted_before=""
# Beside c on the old release, a and b new.
incarnations_mixed() {
  local caller=x-wasmkeep-caller-incarnation callee=x-wasmkeep-incarnation
  local value='^200:[0-9a-f]{16}\.[0-9]+$' n key id staged ended deadline before
  for n in a b c; do pin "$n" || return; done
  incarnation_seen a at-a at-b $caller
  if [ "$RS" = 200 ] && [[ $RB =~ $value ]]; then pass "a call new -> new carries the caller's incarnation: $RB"
  else fail "a call from t/at-a (a) to t/at-b (b): $RS, the callee saw $caller '$RB'"; fi
  incarnation_seen a at-a at-c $caller
  if [ "$RS|$RB" = "200|200:none" ]; then pass "a call new -> $old_short carries no incarnation, and is answered"
  else fail "a call from t/at-a (a) to t/at-c (c, $old_short): $RS, the callee saw $caller '$RB' (want 200:none)"; fi
  incarnation_seen c at-c at-a $caller
  if [ "$RS|$RB" = "200|200:none" ]; then pass "a call $old_short -> new carries no caller's incarnation"
  else fail "a call from t/at-c (c, $old_short) to t/at-a (a): $RS, the callee saw $caller '$RB' (want 200:none)"; fi
  incarnation_seen c at-c at-a $callee
  if [ "$RS" = 200 ] && [[ $RB =~ $value ]]; then pass "its callee is told its own: $RB"
  else fail "a call from t/at-c (c, $old_short) to t/at-a (a): $RS, the callee saw $callee '$RB'"; fi

  # The old CLI and the old node as the owner: done, and counted by nobody.
  # The first new node to run the actor must tell (incarnations_new).
  pin_actor rsu a || return
  req_retry 20 POST a /actor/t/rsu/durable
  incarnation_seen a at-a rsu $callee; uncounted_before=${RB#200:}
  pin_actor rsu c || return
  run_cli restore-old-both old actor restore --app "$APP" --bucket "$BUCKET" t/rsu --txid "$(head_txid rsu)"
  if [ "$RC" = 0 ] && [[ $OUT == *"Restored to txid"* ]]; then
    pass "actor restore by the $old_short CLI at c ($old_short, the owner) is done, which no new node does beside it: $OUT"
  else fail "actor restore by the $old_short CLI at c ($old_short): exit $RC: $OUT"; fi

  # The new CLI: refused before anything is written.
  pin_actor rst a || return
  req_retry 20 POST a /actor/t/rst/durable
  run_cli restore-mixed new actor restore --app "$APP" --bucket "$BUCKET" t/rst --txid "$(head_txid rst)"
  if [ "$RC" != 0 ] && [[ $OUT == *"node c lacks"* ]] && [[ $OUT == *incarnations* ]] && [ -z "$(restore_keys rst)" ]; then
    pass "actor restore by the new CLI beside c ($old_label) is refused, naming it: $OUT"
  else fail "actor restore by the new CLI beside c ($old_label): exit $RC, keys '$(restore_keys rst)': $OUT"; fi
  # The old CLI knows no such word: its request waits at a, a new owner.
  run_cli restore-old-cli old actor restore --app "$APP" --bucket "$BUCKET" t/rst --txid "$(head_txid rst)" --no-wait
  sleep 8
  staged=$(restore_keys rst)
  key=$(printf '%s\n' "$staged" | grep -E '/[0-9a-f]{16}$')
  if [ "$RC" = 0 ] && [ -n "$key" ] && [ "$(printf '%s\n' "$staged" | wc -l)" = 2 ]; then
    pass "a request of the $old_short CLI is not carried out by a (new) while c is on $old_short"
  else fail "a request of the $old_short CLI at a (new): exit $RC, keys '$staged' (want the request and its data, no outcome): $OUT"; return; fi
  # Taken back, and staged again as version 2 for an actor c holds: what a
  # heartbeat out of date could let through.
  s3 "$key" -o "$run/restore-v1" || true
  s3 "$key.ltx" -o "$run/restore.ltx" || true
  del_obj "$key"; del_obj "$key.ltx"
  sed '1s/.*/wasmkeep-restore 2/' "$run/restore-v1" > "$run/restore-v2"
  pin_actor rst c || return
  req_retry 20 POST c /actor/t/rst/durable; before=$RB
  id=00000000000000a2; key=${key%/*}/$id
  s3 "$key.ltx" -X PUT --data-binary "@$run/restore.ltx" >/dev/null || fail "staging the restore's data failed"
  s3 "$key" -X PUT --data-binary "@$run/restore-v2" >/dev/null || fail "staging the version 2 request failed"
  s3 control/changed -X PUT --data-binary "$id" >/dev/null || fail "announcing the version 2 request failed"
  ended=""; deadline=$((SECONDS + 60))
  while [ $SECONDS -lt $deadline ]; do
    ended=$(restore_keys rst | grep "/$id\.[a-z]*$" | grep -v '\.ltx$' || true)
    [ -z "$ended" ] || break
    sleep 1
  done
  req_retry 20 GET c /actor/t/rst/durable
  if [ "$ended" = "$key.refused" ] && [[ $(s3obj "$key.refused") == *"invalid restore request"* ]] && [ "$RB" = "$before" ]; then
    pass "a version 2 request at c ($old_short, the owner) is refused by it and replaces nothing (t/rst still $RB)"
  else fail "a version 2 request at c ($old_short, on '$(holder t/rst)'): outcome '$ended' '$(s3obj "$ended")', t/rst '$before' then '$RB'"; fi
}
# Every node new: the restore is done, and counted; and the one nobody
# counted has ended the incarnation it left.
incarnations_new() {
  local callee=x-wasmkeep-incarnation before after again
  incarnation_seen a at-a rsu $callee; after=${RB#200:}
  incarnation_seen b at-b rsu $callee; again=${RB#200:}
  if [[ $uncounted_before =~ ^[0-9a-f]{16}\.0$ ]] && [[ $after =~ ^[0-9a-f]{16}\.0$ ]] \
    && [ "${after%.*}" != "${uncounted_before%.*}" ] && [ "$again" = "$after" ]; then
    pass "t/rsu, restored by $old_short uncounted, has another incarnation since the upgrade: $uncounted_before, then $after"
  else fail "t/rsu, restored by $old_short uncounted: '$uncounted_before', then '$after' and '$again' (want another scope, the same twice)"; fi
  incarnation_seen a at-a rst $callee; before=${RB#200:}
  run_cli restore-new new actor restore --app "$APP" --bucket "$BUCKET" t/rst --txid "$(head_txid rst)"
  incarnation_seen a at-a rst $callee; after=${RB#200:}
  if [ "$RC" = 0 ] && [[ $before == *.0 ]] && [[ $after == *.1 ]] && [ "$before" != "$after" ]; then
    pass "actor restore on a cluster of $(versions) is done, and counted: $before, then $after"
  else fail "actor restore on a cluster of $(versions): exit $RC, incarnation '$before' then '$after' (want .0 then .1): $OUT"; fi
}

# ---------------------------------------------------------------- the wait after a restore
# Beside c on the old release, a and b new.
restore_wait_mixed() {
  local key id=00000000000000a3 before ended deadline
  pin_actor rsw a || return
  req_retry 20 POST a /actor/t/rsw/durable
  run_cli restore-wait-mixed new actor restore --app "$APP" --bucket "$BUCKET" t/rsw --txid "$(head_txid rsw)"
  if [ "$RC" != 0 ] && [[ $OUT == *"node c lacks"* ]] && [[ $OUT == *restore-wait* ]] && [ -z "$(restore_keys rsw)" ]; then
    pass "actor restore by the new CLI beside c ($old_label) is refused, naming it: $OUT"
  else fail "actor restore by the new CLI beside c ($old_label): exit $RC, keys '$(restore_keys rsw)': $OUT"; fi
  # A request of the old CLI waits at a, which does not carry it out. Taken
  # back, and staged as version 3 for an actor c holds.
  run_cli restore-wait-old-cli old actor restore --app "$APP" --bucket "$BUCKET" t/rsw --txid "$(head_txid rsw)" --no-wait
  sleep 8
  key=$(restore_keys rsw | grep -E '/[0-9a-f]{16}$' || true)
  if [ "$RC" = 0 ] && [ -n "$key" ] && [ "$(restore_keys rsw | wc -l)" = 2 ]; then
    pass "a request of the $old_short CLI is not carried out by a (new) while c is on $old_short"
  else fail "a request of the $old_short CLI at a (new): exit $RC, keys '$(restore_keys rsw)': $OUT"; return; fi
  s3 "$key" -o "$run/restore-old" || true
  s3 "$key.ltx" -o "$run/restore-wait.ltx" || true
  del_obj "$key"; del_obj "$key.ltx"
  sed '1s/.*/wasmkeep-restore 3/' "$run/restore-old" > "$run/restore-v3"
  pin_actor rsw c || return
  req_retry 20 POST c /actor/t/rsw/durable; before=$RB
  key=${key%/*}/$id
  s3 "$key.ltx" -X PUT --data-binary "@$run/restore-wait.ltx" >/dev/null || fail "staging the restore's data failed"
  s3 "$key" -X PUT --data-binary "@$run/restore-v3" >/dev/null || fail "staging the version 3 request failed"
  s3 control/changed -X PUT --data-binary "$id" >/dev/null || fail "announcing the version 3 request failed"
  ended=""; deadline=$((SECONDS + 60))
  while [ $SECONDS -lt $deadline ]; do
    ended=$(restore_keys rsw | grep "/$id\.[a-z]*$" | grep -v '\.ltx$' || true)
    [ -z "$ended" ] || break
    sleep 1
  done
  req_retry 20 GET c /actor/t/rsw/durable
  if [ "$ended" = "$key.refused" ] && [ "$RB" = "$before" ]; then
    pass "a version 3 request at c ($old_short, the owner) is refused by it and replaces nothing (t/rsw still $RB)"
  else fail "a version 3 request at c ($old_short, on '$(holder t/rsw)'): outcome '$ended', t/rsw '$before' then '$RB'"; fi
}
# Every node new: the restore is done, the actor waits, then runs.
restore_wait_new() {
  local started waited
  run_cli restore-wait-new new actor restore --app "$APP" --bucket "$BUCKET" t/rsw --txid "$(head_txid rsw)"
  started=$SECONDS
  req GET a /actor/t/rsw/durable
  if [ "$RC" = 0 ] && [ "$RS" = 503 ] && grep -qi '^retry-after: ' "$run/resp.head"; then
    pass "actor restore on a cluster of $(versions) is done, and the actor answers 503 with a retry time: $OUT"
  else fail "actor restore on a cluster of $(versions): exit $RC, then $RS '$RB': $OUT"; fi
  req_retry 90 GET a /actor/t/rsw/durable
  waited=$((SECONDS - started))
  if [ "$RS" = 200 ] && [ $waited -ge 25 ]; then pass "the restored actor runs again after about $waited s"
  else fail "the restored actor after $waited s: $RS '$RB' (want 200 after about 31 s)"; fi
}

# ---------------------------------------------------------------- CLI skew
# One CLI drains a node and puts it back, the new CLI reading the state.
drain_by() { # drain_by CLI ID
  local who; if [ "$1" = old ]; then who=$old_short; else who=new; fi
  run_cli "drain-$1-$2-$step" "$1" cluster drain "$2" --bucket "$BUCKET"
  if [ "$RC" = 0 ] && wait_state "$2" drained 90; then
    pass "$who CLI cluster drain $2 ($(label "${bin[$2]}")) on a cluster of $(versions)"
  else fail "$who CLI cluster drain $2 ($(label "${bin[$2]}")): exit $RC: $OUT"; fi
  run_cli "undrain-$1-$2-$step" "$1" cluster undrain "$2" --bucket "$BUCKET"
  if [ "$RC" = 0 ] && wait_state "$2" serving 60; then
    pass "$who CLI cluster undrain $2 ($(label "${bin[$2]}"))"
  else fail "$who CLI cluster undrain $2 ($(label "${bin[$2]}")): exit $RC: $OUT"; fi
}
# `backup create` of the app by one CLI into an archive.
backup_by() { # backup_by CLI ARCHIVE NAME
  run_cli "$3" "$1" backup create --bucket "$BUCKET" --to "$BACKUP/$2" --app "$APP"
}
# The objects of an archive, one line each (its key, its ETag), sorted,
# into FILE (moto's listing, read without a signature as the bucket was
# made).
archive_list() { # archive_list ARCHIVE FILE
  local token="" page k
  : > "$2.raw"
  for k in $(seq 1 500); do
    page=$(curl -s -G "http://127.0.0.1:$moto_port/${BACKUP#s3://}" --data-urlencode list-type=2 \
      --data-urlencode "prefix=$1/" ${token:+--data-urlencode "continuation-token=$token"})
    printf '%s' "$page" | grep -o '<Key>[^<]*</Key>\|<ETag>[^<]*</ETag>' | paste - - >> "$2.raw"
    token=$(printf '%s' "$page" | sed -n 's:.*<NextContinuationToken>\([^<]*\)</NextContinuationToken>.*:\1:p')
    [ -n "$token" ] || break
  done
  sort "$2.raw" > "$2"; rm -f "$2.raw"
}
# What a refused `backup create` left in an archive, from its listings
# before and after: ADDED and GONE (objects new, and objects removed or
# rewritten), and STARTED, the new objects that are a run's `started`
# record. A run is in an archive once its `complete` record is; a
# `started` alone is a run that did not finish, as after any interruption.
archive_diff() { # archive_diff BEFORE AFTER
  ADDED=$(comm -13 "$1" "$2" | wc -l); GONE=$(comm -23 "$1" "$2" | wc -l)
  STARTED=$(comm -13 "$1" "$2" | grep -c '<Key>[^<]*runs/[^/<]*/started</Key>')
  COMPLETED=$(comm -13 "$1" "$2" | grep -c '<Key>[^<]*\(runs/[^/<]*/complete\|latest\)</Key>')
}
# A command of the old CLI on the finalized cluster that either works or
# is refused: 0 when it was refused. A refusal passes only with the
# message it is known by (PATTERN, an extended regular expression); what a
# command that worked wrote is checked by the caller.
# What a CLI that checks the floor says (0.9 and later); 0.8.1 has no such
# check, and is refused only by what it cannot read.
older_cli='older than the cluster'
old_cli_refused() { # old_cli_refused WHAT PATTERN (after run_cli)
  [ "$RC" != 0 ] || return 1
  if [[ $OUT =~ $2 ]]; then pass "$old_short CLI $1 on the finalized cluster: refused (exit $RC): $OUT"
  else fail "$old_short CLI $1 on the finalized cluster: exit $RC, with another message than /$2/: $OUT"; fi
  return 0
}

# ---------------------------------------------------------------- the returning old node
# Node c is stopped and started on an older release, which must stop
# itself, for the reason REASON names, without ever answering a request or
# writing a lease; the counter goes on through a and b, and c comes back on
# the new version.
# - floor: the current manifest is one it reads, so what stops it is the
#   app's upgrade floor, and its log says so. Once the protected-name
#   deploys of #487 wrote an assets index of the second form (an old side
#   below 0.14), such a node reads that index before the floor and stops
#   on it as unreadable: that reason stands too;
# - manifest: the gated format is current. A node of 0.8.1 reads the
#   current manifest before the floor, and one of 0.8.0 reads no floor:
#   both stop on a manifest they cannot read.
old_node_returns() { # old_node_returns WHEN REASON (floor or manifest) [BINARY]
  local b=${3:-$old_bin} name its_label want log_from t0 answered="" rc="" secs said path code c_version up
  name=$(label "$b"); its_label=$("$b" --version | cut -d' ' -f2)
  case $2 in
    floor) want='older than the floor|upgrade was finalized at'
      if [ "$gate_protected" = 1 ] && [ "${finalized:-0}" = 1 ]; then want="$want|unreadable _assets/index/"; fi ;;
    *) want='unreadable .*manifest' ;;
  esac
  log "---- step $step: node c new -> $name $1, which must not serve"
  if ! new cluster drain c --bucket "$BUCKET" >/dev/null; then fail "drain c refused"; fi
  wait_state c drained 90 || true
  stop_node c
  new cluster undrain c --bucket "$BUCKET" --force >/dev/null 2>&1 || fail "undrain c refused"
  log_from=$(( $(wc -l < "$run/c.log") + 1 ))
  t0=$SECONDS
  start_node c "$b"
  while [ $((SECONDS - t0)) -lt 60 ]; do
    for path in /_wasmkeep/ready /actor/t/ctr/durable; do
      code=$(curl -s -m 2 -o /dev/null -w '%{http_code}' "http://127.0.0.1:${port[c]}$path" || true)
      [ "$code" != 200 ] || answered="$answered $path@$((SECONDS - t0))s"
    done
    if ! kill -0 "${pid[c]}" 2>/dev/null; then wait "${pid[c]}" 2>/dev/null; rc=$?; break; fi
    sleep 0.5
  done
  secs=$((SECONDS - t0))
  said=$(tail -n +"$log_from" "$run/c.log" | grep -E "$want" | head -1 | cut -c1-400)
  if [ -z "$answered" ]; then pass "the $name node, started $1, was never ready and answered no request in $secs s"
  else fail "the $name node answered 200 $1:$answered"; fi
  if [ -z "$rc" ]; then
    fail "the $name node did not stop itself: still running after $secs s: $(tail -n 2 "$run/c.log" | tr '\n' ' ' | cut -c1-400)"
    stop_node c
  else
    pid[c]=
    if [ "$rc" != 0 ] && [ -n "$said" ]; then
      pass "the $name node stopped itself after $secs s (exit $rc), on the $2: $said"
    else
      fail "the $name node exited with $rc after $secs s without the reason /$want/: $(tail -n +"$log_from" "$run/c.log" | tail -n 3 | tr '\n' ' ' | cut -c1-400)"
    fi
  fi
  # The counter goes on through the others.
  check_counter a b
  # It wrote no lease: c's is still the new version's, released, and the
  # app's upgrade is as it was.
  c_version=$(status_json | jq -r '.nodes[] | select(.id == "c") | .version' 2>/dev/null)
  if [ "$c_version" = "$new_label" ]; then pass "the $name node wrote no lease: c's still names $new_label"
  else fail "c's lease names '$c_version' after the $name node's start (want $new_label, never $its_label)"; fi
  up=$(upgrade_state)
  if [[ $up == "one version|$new_minor|"* ]]; then pass "cluster upgrade status is still one version, floor $new_minor ($up)"
  else fail "cluster upgrade status after the $name node's start: '$up' (want one version, floor $new_minor)"; fi
  # Node c back on the new version.
  t0=$SECONDS
  start_node c "$new_bin"
  if wait_ready c 150; then pass "node c (new) ready $((SECONDS - t0))s after its start"; fi
  wait_state c serving 60 || true
}

# ---------------------------------------------------------------- node leases by hand
# A node lease or heartbeat body (format 3) of node ID, as a node writes
# it: STATE (live, released), its written_at in ms, VERSION and APP.
lease_body() { # lease_body ID STATE WRITTEN_AT_MS VERSION APP
  printf 'wasmkeep-node 3\n%s %s\n%s\n%s\nhttp://127.0.0.1:9\n%s\n%s\n\n\nserving\n\ntake\n' \
    "$2" "$(head -c 4 /dev/urandom | od -An -tx1 | tr -d ' \n')" "$3" "$1" "$4" "$5"
}
put_lease() { # put_lease ID STATE WRITTEN_AT_MS VERSION APP
  lease_body "$@" | s3 "nodes/$1" -X PUT --data-binary @- >/dev/null
}
del_obj() { s3 "$1" -X DELETE >/dev/null || true; }
now_ms() { date +%s%3N; }

# ---------------------------------------------------------------- the side app
# Node d serves SIDE_APP alone, on the ports above: the skew check of a
# starting node, and the finalize with no live node, with real binaries.
SIDE_APP=mv/side
start_side() { # start_side BINARY
  local b=$1
  mkdir -p "$run/d/data" "$run/d/cache"; chmod 700 "$run/d" "$run/d/data" "$run/d/cache"
  echo "=== $(date -u +%T) start $(label "$b") ($("$b" --version))" >> "$run/d.log"
  "$b" serve --app "$SIDE_APP" --bucket "$BUCKET" --node-id d \
    --data-dir "$run/d/data" --cache-dir "$run/d/cache" \
    --listen "127.0.0.1:${port[d]}" --advertise "http://127.0.0.1:${port[d]}" \
    --cluster-listen "127.0.0.1:${cport[d]}" --cluster-advertise "https://127.0.0.1:${cport[d]}" \
    --metrics-listen "127.0.0.1:${mport[d]}" --idle-timeout-secs "$idle_secs" \
    --env "t=$run/etc/t.env" --secrets-key "$run/etc/secrets.key" \
    >> "$run/d.log" 2>&1 &
  pid[d]=$!; bin[d]=$b
}
# The side app's upgrade, as `cluster upgrade status` reads it: "STATE|FLOOR IN FORCE".
side_state() {
  new cluster upgrade status --bucket "$BUCKET" --app "$SIDE_APP" --json 2>/dev/null \
    | jq -r '.apps[0] | "\(.state)|\(.floor_in_force)"' 2>/dev/null
}

# ---------------------------------------------------------------- 0. all old
# From here on a failed command is a check's to report, not a reason to stop.
set +e
begin deploy
note "mode: $mode"
# The 0640 env file an install may have (owned by the service user,
# group-readable): 0.8.0 and later refuse it, older releases start.
(umask 027; printf 'MV_ENV=x\n' > "$run/etc/t-0640.env"); chmod 640 "$run/etc/t-0640.env"
mkdir -m 700 "$run/probe-env"
envprobe() { # envprobe BINARY: the exit status within 5 s (124: still running)
  local b=$1 p rc=124
  "$b" serve --actor "t=$test_actor" --env "t=$run/etc/t-0640.env" --data-dir "$run/probe-env/$(label "$b")" \
    --listen 127.0.0.1:$((base + 60)) > "$run/probe-env/$(label "$b").log" 2>&1 &
  p=$!
  for _ in $(seq 1 50); do kill -0 $p 2>/dev/null || break; sleep 0.1; done
  if kill -0 $p 2>/dev/null; then kill $p; wait $p 2>/dev/null || true
  else wait $p 2>/dev/null && rc=0 || rc=$?; fi
  echo $rc
}
rc_old=$(envprobe "$old_bin"); rc_new=$(envprobe "$new_bin")
refuses() { [ "$1" != 124 ] && [ "$1" != 0 ]; }
if before_080 "$old_short"; then old_ok() { [ "$rc_old" = 124 ]; }; old_want="starts"
else old_ok() { refuses "$rc_old"; }; old_want="refuses"; fi
if old_ok && refuses "$rc_new"; then
  pass "env file 0640 owner-readable: $old_short $old_want (exit $rc_old), new refuses (exit $rc_new: $(grep -i 'env' "$run/probe-env/new.log" | head -1 | cut -c1-200))"
else
  fail "env file 0640: $old_short exit '$rc_old' (want: $old_want), new exit '$rc_new' (want non-zero): $(tail -n 2 "$run/probe-env/new.log" | tr '\n' ' ')"
fi

# The pusher class is open to outside requests (its guest answers 403 to
# them): the apart refusal needs a placed wake-up of it, and only a
# request from outside is placed.
# feed, fan and leaf are the gate's: a room, its pusher and an edge under
# the app's own names, which only `apart-from` and `spread` place.
own=(--actor "feed=$test_actor" --actor "fan=$test_actor" --actor "leaf=$test_actor")
old deploy --no-project --app "$APP" --bucket "$BUCKET" \
  --actor "t=$test_actor" "${own[@]}" \
  --actor "room=$old_room" --actor "pusher=$old_room" --actor "edge=$old_room" \
  --actor "directory=$old_room" --actor "relay=$old_room" --front "$old_front" \
  --access room=internal --access pusher=open --access edge=internal \
  --access directory=internal --access relay=internal --writes pusher=batched \
  > "$run/deploy-1.txt" 2>&1 || { cat "$run/deploy-1.txt"; exit 1; }
printf 'sealed-value\n' | old secrets set --app "$APP" --bucket "$BUCKET" \
  --key "$run/etc/secrets.key" --class t MV_SECRET >/dev/null 2>&1 \
  || { echo "secrets set failed" >&2; exit 1; }

# Writes held by a peer need the app on the recorded-head format (ADR 0035,
# section 5): switched on now, while no node of the app has run.
if [ $gate_peer_held = 1 ] || held_early; then
  if old app format --app "$APP" --bucket "$BUCKET" --enable > "$run/app-format.txt" 2>&1; then
    pass "the app switched to the recorded-head format before its first node: $(tail -n 1 "$run/app-format.txt")"
  else fail "app format --enable before the first node: $(tail -n 3 "$run/app-format.txt" | tr '\n' ' ')"; fi
fi

begin "start-$old_short"
for n in "${NODES[@]}"; do start_node "$n" "$old_bin"; done
for n in "${NODES[@]}"; do wait_ready "$n" 90 || { tail -n 20 "$run/$n.log"; exit 1; }; done
wait_state a serving 30 || true

mkdir -p "$run/clients" "$run/clients-small"
# Four clients through each node: twelve, past the test room's edge
# capacity of five, so it splits into edges, spread over the nodes.
node scripts/mixed-version/room-clients.mjs "$run/clients" quiet 4 "${port[a]}" "${port[b]}" "${port[c]}" \
  > "$run/clients.log" 2>&1 &
clients_pid=$!
# One through each node in the room the idle position is checked on.
node scripts/mixed-version/room-clients.mjs "$run/clients-small" small 1 "${port[a]}" "${port[b]}" "${port[c]}" \
  > "$run/clients-small.log" 2>&1 &
small_pid=$!
sleep 8
check_all
# The call limits between two old nodes, to compare with the hop below.
for spec in "97 10" "120 10"; do
  read -r hn hv <<< "$spec"
  req_retry 10 POST b "/actor/t/at-b/call?to=t/at-c&path=%2Fdurable&hn=$hn&hv=$hv"
  note "actors.call $old_short -> $old_short with $hn headers of $hv bytes: $RS '$RB'"
done

# With an old side that has it, the counter's class is `peer-held` from
# here on: its ownership records name a witness during the roll.
if held_early; then
  begin "peer-held-$old_short"
  run_cli deploy-held-old old deploy --no-project --app "$APP" --bucket "$BUCKET" \
    --actor "t=$test_actor" "${own[@]}" \
    --actor "room=$old_room" --actor "pusher=$old_room" --actor "edge=$old_room" \
    --actor "directory=$old_room" --actor "relay=$old_room" --front "$old_front" \
    --access room=internal --access pusher=open --access edge=internal \
    --access directory=internal --access relay=internal --writes pusher=batched \
    "${held_flag[@]}"
  if [ "$RC" = 0 ]; then pass "$old_short CLI deploy of the counter's class as peer-held on a cluster of $(versions): $(tail -n 1 "$run/deploy-held-old.txt")"
  else fail "$old_short CLI deploy with writes = \"peer-held\" on the old cluster: exit $RC: $OUT"; fi
  sleep 8
  named=""
  for k in 1 2 3 4 5 6; do
    req_retry 20 POST a "/actor/t/roll-$k/durable"
    rec=$(s3obj "state/$APP/owners/t/roll-$k")
    w=$(printf '%s\n' "$rec" | sed -n 's/^witness \([^ -][^ ]*\) .*/\1/p')
    if [ "$RS" = 200 ] && [ "$(printf '%s\n' "$rec" | head -1)" = "wasmkeep-owner 3" ] && [ -n "$w" ]; then
      named="t/roll-$k on ${RNODE}, witness $w"; break
    fi
  done
  if [ -n "$named" ]; then pass "on the old cluster a tenure of the peer-held class names a witness: $named"
  else fail "on the old cluster no tenure of the peer-held class named a witness in 6 actors"; fi
  check_all
fi

# The control: the old pusher and room on old nodes.
begin "idle-$old_short"
idle_check 0 "$old_short pusher, $old_short room, all $old_short"

# A database written by the old version, opened by the new one after the
# upgrade: a table under the reserved prefix (refused since 0.7.0), a
# plain one, and one big enough that sorting it is a long statement.
begin "sqlite-$old_short"
big_sort="SELECT x FROM big ORDER BY x DESC LIMIT 1"
for sql in "CREATE TABLE _wasmkeep_legacy (x INTEGER)" \
           "CREATE TABLE plain_t (x INTEGER)" "INSERT INTO plain_t VALUES (1)" \
           "CREATE TABLE big (x BLOB)" \
           "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 300000) INSERT INTO big SELECT randomblob(16) FROM c" \
           "$big_sort"; do
  req_retry 20 POST a /actor/t/sqlx/sql --data-binary "$sql"
  note "$old_short sql '${sql:0:60}' on ${RNODE}: $RS $RB"
done

# ---------------------------------------------------------------- 1..3 upgrade
phase=upgrade
if [ $markers_required = 1 ]; then
  # Apps born on the supported previous release are already cleaned.
  begin markers-before-upgrade
  run_cli markers-status-before new cluster upgrade status --bucket "$BUCKET" --json
  st=$(jq -r --arg a "$APP" '.markers[] | select(.app == $a) | .state' "$run/markers-status-before.txt" 2>/dev/null)
  if [ "$RC" = 0 ] && [ "$st" = cleaned ]; then pass "new CLI cluster upgrade status before the upgrade: $APP, born on $old_short, cleaned, exit 0"
  else fail "new CLI cluster upgrade status before the upgrade: exit $RC, $APP '$st' (want cleaned, exit 0): $OUT"; fi
fi
# A leftover pre-lease heartbeat must not keep either supported version
# from serving. Leave it across the first 0.12 start to exercise the skew
# check's unreadable-object wait, then delete it by key with the new CLI.
begin retired-heartbeat
retired_heartbeat_present=1
s3 nodes/retired -X PUT --data-binary $'wasmkeep-node 2\nretired\nhttp://retired\n0.3.0\n1\nmv/test\n' >/dev/null \
  || fail "writing the retired heartbeat failed"
begin upgrade-a; swap a "$new_bin" || exit 1

begin retired-heartbeat-forget
for n in a b c; do
  if wait_ready "$n" 30; then pass "node $n ($(label "${bin[$n]}")) serves beside the leftover heartbeat"; fi
done
check_counter
run_cli retired-fence new cluster fence retired --bucket "$BUCKET"
if [ "$RC" != 0 ] && [[ $OUT == *"does not decode"* ]] && [ -n "$(s3obj nodes/retired)" ]; then
  pass "fence refuses the unreadable heartbeat and keeps it: $OUT"
else fail "fence of the retired heartbeat: exit $RC: $OUT"; fi
run_cli retired-forget new cluster forget retired --bucket "$BUCKET"
if [ "$RC" = 0 ] && [[ $OUT == *"unreadable object nodes/retired"* ]] && [ -z "$(s3obj nodes/retired)" ]; then
  pass "forget removes the retired heartbeat by its key: $OUT"
else fail "forget of the retired heartbeat: exit $RC: $OUT"; fi
retired_heartbeat_present=0
check_status

# Both CLIs on the mixed cluster (a new; b, c old). The new CLI deploys the
# pusher from this checkout's SDK, every other room class from the old
# one's; the old CLI then deploys the same with a configuration for t.
# Each seals a secret, read on every node by every later step.
begin cli-skew
if new deploy --no-project --app "$APP" --bucket "$BUCKET" \
  --actor "t=$test_actor" "${own[@]}" \
  --actor "room=$old_room" --actor "pusher=$new_room" --actor "edge=$old_room" \
  --actor "directory=$old_room" --actor "relay=$old_room" "${held_flag[@]}" \
  > "$run/deploy-2.txt" 2>&1; then
  pass "new CLI deploy on a cluster of $(versions): $(tail -n 1 "$run/deploy-2.txt")"
else fail "new CLI deploy: $(tr '\n' ' ' < "$run/deploy-2.txt")"; fi
seal new MV_SECRET2 new-sealed
printf 'MV_CONFIG=from-old-cli\n' > "$run/etc/t.config"
if old deploy --no-project --app "$APP" --bucket "$BUCKET" \
  --actor "t=$test_actor" "${own[@]}" \
  --actor "room=$old_room" --actor "pusher=$new_room" --actor "edge=$old_room" \
  --actor "directory=$old_room" --actor "relay=$old_room" --config "t=$run/etc/t.config" \
  "${held_flag[@]}" > "$run/deploy-3.txt" 2>&1; then
  pass "$old_short CLI deploy on a cluster of $(versions): $(tail -n 1 "$run/deploy-3.txt")"
else fail "$old_short CLI deploy: $(tr '\n' ' ' < "$run/deploy-3.txt")"; fi
seal old MV_SECRET3 old-sealed
# Each CLI drains a node of the other version, and puts it back.
drain_by old a
drain_by new c
# Each CLI makes a backup of the app, into an archive of its own.
backup_by new new backup-new-mixed
if [ "$RC" = 0 ]; then pass "new CLI backup create on a cluster of $(versions): $(tail -n 1 "$run/backup-new-mixed.txt")"
else fail "new CLI backup create on a cluster of $(versions): exit $RC: $OUT"; fi
backup_by old old backup-old-mixed
if [ "$RC" = 0 ]; then pass "$old_short CLI backup create on a cluster of $(versions): $(tail -n 1 "$run/backup-old-mixed.txt")"
else fail "$old_short CLI backup create on a cluster of $(versions): exit $RC: $OUT"; fi
begin restore-below-generation-floor
restore_prefix=restore-scratch
s3 "$restore_prefix/formats/$APP/floor" -X PUT --data-binary $'wasmkeep-floor 1\n0.9\n' >/dev/null \
  || fail "writing the restore target's floor failed"
restore_node=$(printf 'wasmkeep-node 3\nreleased restore-old\n%s\nrestore-old\nhttp://restore-old\n%s\n%s\n\n\nserving\n\nrestore genfloor\n' "$(($(now_ms) - 60000))" "$old_label" "$APP")
s3 "$restore_prefix/nodes/restore-old" -X PUT --data-binary "$restore_node" >/dev/null \
  || fail "writing the restore target's registered node failed"
run_cli restore-below-floor new backup restore --from "$BACKUP/old" --app "$APP" --bucket "$BUCKET/$restore_prefix"
# Archive verification precedes the refusal; inspect its complete output.
OUT=$(tail -n 1 "$run/restore-below-floor.txt")
if [ "$RC" != 0 ] && grep -q 'registered nodes' "$run/restore-below-floor.txt" \
  && grep -q 'wasmkeep cluster upgrade finalize' "$run/restore-below-floor.txt" \
  && grep -q 'wasmkeep cluster markers clean' "$run/restore-below-floor.txt"; then
  pass "restore below floor 0.10 with a registered node refuses, naming finalize and cleanup: $OUT"
else fail "restore below floor 0.10: exit $RC: $OUT"; fi
restore_keys=$(s3 "?list-type=2&prefix=$restore_prefix/" | grep -o '<Key>[^<]*</Key>' | wc -l)
if [ "$restore_keys" = 2 ] && [ "$(s3obj "$restore_prefix/formats/$APP/floor" | tail -1)" = 0.9 ] \
  && [ "$(s3obj "$restore_prefix/nodes/restore-old")" = "$restore_node" ]; then
  pass "the refused restore kept exactly the target's floor and registered node, with no writes"
else fail "the refused restore changed the target ($restore_keys keys)"; fi
del_obj "$restore_prefix/nodes/restore-old"
del_obj "$restore_prefix/formats/$APP/floor"

sleep 8
for n in "${NODES[@]}"; do
  req_retry 20 GET "$n" "/actor/t/at-$n/env?name=MV_CONFIG"
  if [ "$RS" = 200 ] && [ "$RB" = "from-old-cli wasi=unset" ]; then
    pass "configuration deployed by the $old_short CLI, via $n ($(label "${bin[$n]}")) on ${RNODE}"
  else fail "configuration deployed by the $old_short CLI, via $n on '${RNODE}': $RS '$RB'"; fi
done
check_status
check_sealed
publish 2
check_room "after both CLIs deployed"

begin idle-new-pusher-old-room
idle_check 1 "new pusher, $old_short room, nodes $(versions)"

# Request heads and calls across an old -> new hop (t/at-a on a).
begin limits
pin a || true; pin b || true
hdrs() { local k; for k in $(seq 1 "$1"); do printf -- '-H\nx-mv-%03d: v\n' "$k"; done; }
for count in 90 95 99; do
  mapfile -t h < <(hdrs "$count")
  req GET a /actor/t/at-a/durable "${h[@]}"; direct="$RS"
  req GET b /actor/t/at-a/durable "${h[@]}"; hop="$RS on ${RNODE}"
  note "$count client headers to t/at-a (new): direct $direct, via b ($old_short) $hop"
  [ "${hop%% *}" = "$direct" ] || fail "$count headers: direct $direct but via $old_short $hop"
done
for spec in "97 10" "120 10" "60 1000"; do
  read -r hn hv <<< "$spec"
  req_retry 10 POST b "/actor/t/at-b/call?to=t/at-a&path=%2Fdurable&hn=$hn&hv=$hv"
  note "actors.call $old_short -> new with $hn headers of $hv bytes: $RS '$RB'"
  req_retry 10 POST a "/actor/t/at-a/call?to=t/at-b&path=%2Fdurable&hn=$hn&hv=$hv"
  note "actors.call new -> $old_short with $hn headers of $hv bytes: $RS '$RB'"
done

# Kept apart on the mixed cluster: sent on by the new node, and refused by
# the new node to an old sender. c, b's other peer, is drained for the
# refusal, so that b places on a.
begin apart-new-receives
apart_sent a
apart_refused a c
check_placement

begin drain-new-with-room
drain_room a

begin upgrade-b; swap b "$new_bin" || exit 1

# Every room class from this checkout's SDK (the front stays the old one).
begin room-new-sdk
if new deploy --no-project --app "$APP" --bucket "$BUCKET" \
  --actor "t=$test_actor" "${own[@]}" \
  --actor "room=$new_room" --actor "pusher=$new_room" --actor "edge=$new_room" \
  --actor "directory=$new_room" --actor "relay=$new_room" "${held_flag[@]}" \
  > "$run/deploy-4.txt" 2>&1; then
  pass "new CLI deploy of every room class on a cluster of $(versions): $(tail -n 1 "$run/deploy-4.txt")"
else fail "new CLI deploy: $(tr '\n' ' ' < "$run/deploy-4.txt")"; fi
sleep 8
publish 2
check_room "after the room classes' redeploy"
begin idle-new-pusher-new-room
idle_check 1 "new pusher, new room, nodes $(versions)"

# Kept apart the other way: sent on by the old node, and refused by the
# old node to a new sender (b). a, the lighter of b's peers, is drained
# for the refusal, so that b places on c.
begin apart-old-receives
apart_sent c
apart_refused c a
check_placement

if minor_ge "$new_minor" 0.10; then
  # ADR 0020, amendment of 2026-11-27: the lowest-id live node of the app,
  # a (new), removes a released node lease a day after its release, once
  # the app is finalized at 0.9 (it was born there) and no live node is
  # older than 0.9: here beside a node of $old_short. A lease released two
  # days ago, of a node z that no record names, must go, with the steps
  # of `cluster forget` (its mark, then its delete).
  begin lease-removal
  removed_before=$(metric a wasmkeep_node_lease_removals_total 'outcome="removed"')
  put_lease z released $(( $(now_ms) - 2 * 86400000 )) "$old_label" "$APP" \
    || fail "writing a released lease for z to moto failed"
  # The control: y, released a minute ago, stays (removed by hand after).
  put_lease y released $(( $(now_ms) - 60000 )) "$old_label" "$APP" \
    || fail "writing a released lease for y to moto failed"
  [[ $(s3obj nodes/y) == "wasmkeep-node 3"$'\n'"released "* ]] || fail "y's lease reads back as '$(s3obj nodes/y | head -2 | tr '\n' ' ')'"
  deadline=$((SECONDS + 90)); gone=0
  while [ $SECONDS -lt $deadline ]; do
    [ -n "$(s3obj nodes/z)" ] || { gone=1; break; }
    sleep 1
  done
  removed_after=$(metric a wasmkeep_node_lease_removals_total 'outcome="removed"')
  if [ $gone = 1 ] && [ "$removed_after" -gt "$removed_before" ]; then
    pass "a removed z's lease, released two days before, on a cluster of $(versions) (a's removals: $removed_before -> $removed_after)"
  else
    fail "z's released lease on a cluster of $(versions): $( [ $gone = 1 ] && echo gone || echo 'still there after 90 s'), a's removals $removed_before -> $removed_after; outcomes: $(curl -s "http://127.0.0.1:${mport[a]}/metrics" | grep '^wasmkeep_node_lease_removals_total' | tr '\n' ' ')"
  fi
  del_obj nodes/z
  if [[ $(s3obj nodes/y) == "wasmkeep-node 3"$'\n'"released "* ]]; then pass "y's lease, released a minute before, is kept"
  else fail "y's lease, released a minute before: '$(s3obj nodes/y | head -2 | tr '\n' ' ')'"; fi
  del_obj nodes/y
  note "a's lease removal: $(curl -s "http://127.0.0.1:${mport[a]}/metrics" | grep '^wasmkeep_node_lease_removals_total' | tr '\n' ' ')"
  check_status
fi

if [ $gated = 1 ]; then
  # ---------------------------------------------------------------- the gate, one old node live
  # a and b new, c on the old release: nothing behind the floor is written.
  phase=gate
  begin "gate-beside-$old_short"
  project_file "$run/project/plain" 0
  project_file "$run/project/keys" 1
  project_file "$run/project/held" 1 1
  project_file "$run/project/connection" 0 0 1
  project_file "$run/project/redis" 0 0 redis
  project_file "$run/project/mysql" 0 0 mysql
  project_file "$run/project/nats" 0 0 nats
  project_file "$run/project/pgtx" 0 0 pgtx
  project_file "$run/project/pooltotal" 0 0 pooltotal
  project_file "$run/project/allowconnection" 0 0 allowconnection
  # The file without the keys is the app as it is: accepted beside the old
  # node, in a format it reads.
  run_cli deploy-file-plain new deploy --project "$run/project/plain" --bucket "$BUCKET" --yes
  if [ "$RC" = 0 ]; then pass "new CLI deploy from the project file, without the keys, on a cluster of $(versions): $(tail -n 1 "$run/deploy-file-plain.txt")"
  else fail "new CLI deploy from the project file, without the keys: exit $RC: $OUT"; fi
  note "the plan of the project file's first deploy: $(grep -v '^ *$' "$run/deploy-file-plain.txt" | head -12 | tr '\n' '|' | cut -c1-600)"
  sleep 8
  check_counter
  gate_names=""
  if [ $gate_manifest = 1 ]; then
    gated_refused deploy-keys-mixed
    case $OUT in *"c ($old_label"*) gate_names="the deploy's refusal" ;; esac
    if [[ $OUT == *"needs every node at $new_minor"* ]] && [[ $OUT == *"upgrade floor is $old_minor"* ]]; then
      pass "the refusal is the floor's: the format needs every node at $new_minor, and the floor is $old_minor"
    else fail "the refusal is not the floor's (needs every node at $new_minor, upgrade floor is $old_minor): $OUT"; fi
  fi
  if [ $gate_peer_held = 1 ]; then
    # Manifest 9 beside the old node: refused, naming it (not the floor,
    # which is always below 0.12 beside it) and the word it lacks.
    held_refused deploy-held-mixed
    if [[ $OUT == *"c ($old_label"* ]] && [[ $OUT == *"witness"* ]]; then
      pass "the peer-held deploy's refusal names node c ($old_label) and the word \`witness\`"
      gate_names=${gate_names:+$gate_names and }"the peer-held deploy's refusal"
    else fail "the peer-held deploy's refusal beside c ($old_label) does not name it and \`witness\`: $OUT"; fi
    strict_only "beside a live $old_short node"
  fi
  if [ $gate_connect = 1 ]; then
    # Manifest 10 and the `_connection` scope beside the old node: refused,
    # naming it and the word it lacks, whether or not the new side carries
    # the connector.
    connection_refused deploy-connection-mixed
    if [[ $OUT == *"c ($old_label"* ]] && [[ $OUT == *"connect"* ]]; then
      pass "the connection deploy's refusal names node c ($old_label) and the word \`connect\`"
      gate_names=${gate_names:+$gate_names and }"the connection deploy's refusal"
    else fail "the connection deploy's refusal beside c ($old_label) does not name it and \`connect\`: $OUT"; fi
    connection_secret_refused secrets-connection-mixed
    if [[ $OUT == *"c ($old_label"* ]] && [[ $OUT == *"connect"* ]]; then
      pass "the _connection secret's refusal names node c ($old_label) and the word \`connect\`"
    else fail "the _connection secret's refusal beside c ($old_label) does not name it and \`connect\`: $OUT"; fi
  fi
  if [ $gate_redis = 1 ]; then
    # A Redis connection beside the old node, which reads the kind as one
    # it does not carry: refused, naming it.
    redis_refused deploy-redis-mixed
    if [[ $OUT == *"c ($old_label"* ]] && [[ $OUT == *"connection kind redis"* ]]; then
      pass "the redis deploy's refusal names node c ($old_label) and the redis connection"
    else fail "the redis deploy's refusal beside c ($old_label) does not name it: $OUT"; fi
  fi
  if [ $gate_mysql = 1 ]; then
    # A MySQL connection beside the old node, which reads the kind as one
    # it does not carry: refused, naming it.
    mysql_refused deploy-mysql-mixed
    if [[ $OUT == *"c ($old_label"* ]] && [[ $OUT == *"connection kind mysql"* ]]; then
      pass "the mysql deploy's refusal names node c ($old_label) and the mysql connection"
    else fail "the mysql deploy's refusal beside c ($old_label) does not name it: $OUT"; fi
  fi
  if [ $gate_nats = 1 ]; then
    # A NATS connection beside the old node, which reads the kind as one
    # it does not carry: refused, naming it.
    nats_refused deploy-nats-mixed
    if [[ $OUT == *"c ($old_label"* ]] && [[ $OUT == *"connection kind nats"* ]]; then
      pass "the nats deploy's refusal names node c ($old_label) and the nats connection"
    else fail "the nats deploy's refusal beside c ($old_label) does not name it: $OUT"; fi
  fi
  if [ $gate_pgtx = 1 ]; then
    # A connection line with `transaction-timeout-ms` beside the old node,
    # which refuses the line and the manifest with it: refused, naming it.
    pgtx_refused deploy-pgtx-mixed
    if [[ $OUT == *"c ($old_label"* ]] && [[ $OUT == *"connection keys"* ]]; then
      pass "the transaction-timeout-ms deploy's refusal names node c ($old_label) and the connection keys"
    else fail "the transaction-timeout-ms deploy's refusal beside c ($old_label) does not name it: $OUT"; fi
  fi
  if [ $gate_pooltotal = 1 ]; then
    # A connection line with `pool-total` beside the old node, which
    # refuses the line and the manifest with it: refused, naming it.
    pooltotal_refused deploy-pooltotal-mixed
    if [[ $OUT == *"c ($old_label"* ]] && [[ $OUT == *"connection total"* ]]; then
      pass "the pool-total deploy's refusal names node c ($old_label) and the connection total"
    else fail "the pool-total deploy's refusal beside c ($old_label) does not name it: $OUT"; fi
  fi
  if [ $gate_allowconnection = 1 ]; then
    # A connection line with `allow-connection` beside the old node, which
    # refuses the line and the manifest with it: refused, naming it.
    allowconnection_refused deploy-allowconnection-mixed
    if [[ $OUT == *"c ($old_label"* ]] && [[ $OUT == *"connection allow"* ]]; then
      pass "the allow-connection deploy's refusal names node c ($old_label) and the format \`connection allow\`"
    else fail "the allow-connection deploy's refusal beside c ($old_label) does not name it: $OUT"; fi
  fi
  if [ $gate_hosts = 1 ]; then
    # A URL of several hosts beside the old node, which refuses it: not
    # sealed, naming the node.
    hosts_secret_set secrets-hosts-mixed
    if [ "$RC" != 0 ] && [[ $OUT == *"c ($old_label"* ]] && [[ $OUT == *"connection url hosts"* ]]; then
      pass "a URL with several hosts is refused beside c ($old_label), naming it"
    else fail "a URL with several hosts beside c ($old_label): exit $RC: $OUT"; fi
  fi
  # One swap so far with a node of the new release up: its six tenures may
  # all have named the other node. The reading before the finalize, three
  # swaps later, must have one.
  if [ $gate_rewrite = 1 ]; then no_second_write "beside a live $old_short node" 0; fi
  if [ $gate_incarnations = 1 ]; then
    begin "incarnations-beside-$old_short"
    incarnations_mixed
    begin "gate-finalize-beside-$old_short"
  fi
  if [ $gate_restore_wait = 1 ]; then
    begin "restore-wait-beside-$old_short"
    restore_wait_mixed
    begin "gate-finalize-beside-$old_short"
  fi
  # What the refusal sends the operator to: refused too, naming the node.
  run_cli finalize-mixed new cluster upgrade finalize --bucket "$BUCKET" --app "$APP" --yes
  if [ "$RC" != 0 ] && [[ $OUT == *"c ($old_label"* ]]; then
    pass "cluster upgrade finalize beside a live $old_short node is refused, naming it (exit $RC): $OUT"
    gate_names=${gate_names:+$gate_names and }"the refusal of \`cluster upgrade finalize\`"
  else fail "cluster upgrade finalize beside a live $old_short node: exit $RC: $OUT"; fi
  if [ -n "$gate_names" ]; then pass "node c ($old_label) is named by $gate_names"
  else fail "nothing names node c ($old_label) as what blocks the gated deploy"; fi
  up=$(upgrade_state)
  if [[ $up == "mixed|$old_minor|"* ]]; then pass "cluster upgrade status: mixed, floor $old_minor ($up)"
  else fail "cluster upgrade status on a cluster of $(versions): '$up' (want mixed, floor $old_minor)"; fi

  # ---------------------------------------------------------------- tracing, one old node live
  # ADR 0044, section 4 and "Not settled", 11: a node follows the sampled
  # flag of a hop only from a node that announces `traces`, which sets the
  # header itself. A node of the old release passes on what a client sent.
  # With --trace-sample 0 no node samples by a draw, so a span exported is a
  # flag followed.
  phase=traces
  begin traces
  traces_ready=1
  for n in a b; do
    w=$(words "$n")
    if [[ " $w " == *" traces "* ]]; then pass "node $n (new, tracing on) announces \`traces\`"
    else fail "node $n (new, started with --otlp-endpoint) does not announce \`traces\`: '$w'"; traces_ready=0; fi
  done
  w=$(words c)
  if [ "${bin[c]}" = "$old_bin" ] && [[ " $w " != *" traces "* ]]; then pass "node c ($old_short) does not announce \`traces\`"
  else fail "node c is not a live $old_short node without \`traces\`: $(label "${bin[c]}"), '$w'"; traces_ready=0; fi
  pin_actor tr-b b || traces_ready=0
  pin_actor tr-c c || traces_ready=0
  hex16='[0-9a-f]{16}'
  # 1. Asking to be sampled, through the old node, to an actor on b: c
  #    forwards it with the client's header. b continues the trace and does
  #    not follow the flag: its guest sees the flag off.
  traceparent 01; id_old=$TID
  header_seen c tr-b
  if [ "$RS" = 200 ] && [ "$RNODE" = b ] && [[ $RB =~ ^00-$id_old-$hex16-00$ ]]; then
    pass "a client's sampled traceparent forwarded by c ($old_short) is not followed on b: its guest received $RB"
  else fail "a client's sampled traceparent forwarded by c ($old_short) to b: $RS on '${RNODE}', the guest received '$RB' (want 00-$id_old-<span>-00)"; fi
  # 2. The same from outside, straight to b, which does not trust it.
  traceparent 01; id_out=$TID
  header_seen b tr-b
  if [ "$RS" = 200 ] && [ "$RNODE" = b ] && [[ $RB =~ ^00-$id_out-$hex16-00$ ]]; then
    pass "a client's sampled traceparent sent to b (no --trace-trust-incoming) is not followed: its guest received $RB"
  else fail "a client's sampled traceparent sent to b: $RS on '${RNODE}', the guest received '$RB' (want 00-$id_out-<span>-00)"; fi
  # 3. The same through a, which trusts it: a samples, and b follows a's hop.
  traceparent 01; id_new=$TID
  header_seen a tr-b
  if [ "$RS" = 200 ] && [ "$RNODE" = b ] && [[ $RB =~ ^00-$id_new-$hex16-01$ ]]; then
    pass "the same through a (new, --trace-trust-incoming) is followed on b: its guest received $RB"
  else fail "a client's sampled traceparent through a to b: $RS on '${RNODE}', the guest received '$RB' (want 00-$id_new-<span>-01)"; fi
  followed=1
  for n in a b; do
    if wait_exported "$n" "$id_new" 20; then pass "node $n exported spans of the trace that came through a ($id_new)"
    else fail "node $n exported no span of the trace that came through a ($id_new) within 20 s"; followed=0; fi
  done
  # b's exporter has delivered since: what it did not send by now, it never made.
  sleep 3
  leaked=""
  for n in a b; do
    for id in "$id_old" "$id_out"; do ! exported "$n" "$id" || leaked="$leaked $n:$id"; done
  done
  if [ $traces_ready = 1 ] && [ $followed = 1 ] && [ -z "$leaked" ]; then
    pass "no span exported for the trace forwarded by c ($old_short) nor for the one sent straight to b (the collector had b's spans of the followed trace by then)"
  elif [ -n "$leaked" ]; then fail "spans exported for a trace whose flag must not be followed:$leaked"
  else fail "not shown that the flag forwarded by c is not followed: b exported nothing at all, or the nodes were not as the check needs"; fi
  # 4. ADR 0043, section 8, 7: a hop from a tracing node to the old one
  #    passes, and the old node's guest receives the hop's header as any
  #    other: a's, in the client's trace, sampled.
  traceparent 01; id_wire=$TID
  header_seen a tr-c
  if [ "$RS" = 200 ] && [ "$RNODE" = c ] && [[ $RB =~ ^00-$id_wire-$hex16-01$ ]] && [ "$RB" != "$TP" ]; then
    pass "a forward from a (tracing) to c ($old_short) passes, and c's guest received a's traceparent as an ordinary header: $RB"
  else fail "a forward from a (tracing) to c ($old_short): $RS on '${RNODE}', the guest received '$RB' (the client sent $TP)"; fi
  note "the collector: $(cat "$run/otlp/a.hex" 2>/dev/null | wc -l) exports from a, $(cat "$run/otlp/b.hex" 2>/dev/null | wc -l) from b"
  check_calls

fi

phase=upgrade
begin upgrade-c; swap c "$new_bin" || exit 1

# The old version's database, now on a new node.
begin sqlite
new actor move --app "$APP" --bucket "$BUCKET" t/sqlx --to b >/dev/null 2>&1 || true
sleep 3
for sql in "SELECT count(*) FROM plain_t" "INSERT INTO plain_t VALUES (2)" \
           "ALTER TABLE plain_t ADD COLUMN y INTEGER" "SELECT count(*) FROM big" "$big_sort"; do
  req_retry 20 POST b /actor/t/sqlx/sql --data-binary "$sql"
  note "new sql '${sql:0:60}' on ${RNODE}: $RS $RB"
done
req_retry 20 POST b /actor/t/sqlx/sql --data-binary "SELECT count(*) FROM plain_t"
if [ "$RS" = 200 ] && [[ $RB == ok:* ]]; then pass "$old_short database read and written on new"
else fail "$old_short database on new: $RS $RB"; fi

upgrade_secs=$((SECONDS - started_at))

# ---------------------------------------------------------------- back and forward
# Before anything is finalized, one node back to the old release and up
# again: gating like the rest.
phase=back
begin downgrade-c; swap c "$old_bin"
begin upgrade-c-again; swap c "$new_bin" || exit 1

if [ $gated = 1 ]; then
  # ---------------------------------------------------------------- the gate, every node new
  phase=gate
  begin gate-before-finalize
  up=$(upgrade_state)
  if [[ $up == "finalize pending|$old_minor|"* ]]; then pass "cluster upgrade status: finalize pending, floor $old_minor ($up)"
  else fail "cluster upgrade status with every node new: '$up' (want finalize pending, floor $old_minor)"; fi
  if [ $gate_manifest = 1 ]; then
    gated_refused deploy-keys-unfinalized
    if [[ $OUT == *"needs every node at $new_minor"* ]] && [[ $OUT == *"upgrade floor is $old_minor"* ]] \
      && [[ $OUT == *"cluster upgrade finalize"* ]]; then
      pass "with every node new the refusal names the floor ($old_minor) and \`cluster upgrade finalize\`"
    else fail "with every node new the refusal does not name the floor $old_minor and finalize: $OUT"; fi
  fi
  if [ $gate_peer_held = 1 ]; then
    held_refused deploy-held-unfinalized
    if [[ $OUT == *"upgrade floor at $new_minor, and it is $old_minor"* ]] && [[ $OUT == *"cluster upgrade finalize"* ]]; then
      pass "with every node new the peer-held deploy's refusal names the floor ($old_minor) and \`cluster upgrade finalize\`"
    else fail "with every node new the peer-held deploy's refusal does not name the floor $old_minor and finalize: $OUT"; fi
    strict_only "before the finalize"
  fi
  if [ $gate_connect = 1 ]; then
    connection_refused deploy-connection-unfinalized
    connection_unfinalized_ok "connection deploy's"
    connection_secret_refused secrets-connection-unfinalized
    connection_unfinalized_ok "_connection secret's"
  fi
  if [ $gate_redis = 1 ]; then
    redis_refused deploy-redis-unfinalized
    if [[ $OUT == *"upgrade floor is $old_minor"* ]] && [[ $OUT == *"cluster upgrade finalize"* ]]; then
      pass "with every node new the redis deploy's refusal names the floor ($old_minor) and \`cluster upgrade finalize\`"
    else fail "with every node new the redis deploy's refusal does not name the floor $old_minor and finalize: $OUT"; fi
  fi
  if [ $gate_mysql = 1 ]; then
    mysql_refused deploy-mysql-unfinalized
    if [[ $OUT == *"upgrade floor is $old_minor"* ]] && [[ $OUT == *"cluster upgrade finalize"* ]]; then
      pass "with every node new the mysql deploy's refusal names the floor ($old_minor) and \`cluster upgrade finalize\`"
    else fail "with every node new the mysql deploy's refusal does not name the floor $old_minor and finalize: $OUT"; fi
  fi
  if [ $gate_nats = 1 ]; then
    nats_refused deploy-nats-unfinalized
    if [[ $OUT == *"upgrade floor is $old_minor"* ]] && [[ $OUT == *"cluster upgrade finalize"* ]]; then
      pass "with every node new the nats deploy's refusal names the floor ($old_minor) and \`cluster upgrade finalize\`"
    else fail "with every node new the nats deploy's refusal does not name the floor $old_minor and finalize: $OUT"; fi
  fi
  if [ $gate_pooltotal = 1 ]; then
    pooltotal_refused deploy-pooltotal-unfinalized
    if [[ $OUT == *"upgrade floor is $old_minor"* ]] && [[ $OUT == *"cluster upgrade finalize"* ]]; then
      pass "with every node new the pool-total deploy's refusal names the floor ($old_minor) and \`cluster upgrade finalize\`"
    else fail "with every node new the pool-total deploy's refusal does not name the floor $old_minor and finalize: $OUT"; fi
  fi
  if [ $gate_allowconnection = 1 ]; then
    allowconnection_refused deploy-allowconnection-unfinalized
    if [[ $OUT == *"upgrade floor is $old_minor"* ]] && [[ $OUT == *"cluster upgrade finalize"* ]]; then
      pass "with every node new the allow-connection deploy's refusal names the floor ($old_minor) and \`cluster upgrade finalize\`"
    else fail "with every node new the allow-connection deploy's refusal does not name the floor $old_minor and finalize: $OUT"; fi
  fi
  if [ $gate_pgtx = 1 ]; then
    pgtx_refused deploy-pgtx-unfinalized
    if [[ $OUT == *"upgrade floor is $old_minor"* ]] && [[ $OUT == *"cluster upgrade finalize"* ]]; then
      pass "with every node new the transaction-timeout-ms deploy's refusal names the floor ($old_minor) and \`cluster upgrade finalize\`"
    else fail "with every node new the transaction-timeout-ms deploy's refusal does not name the floor $old_minor and finalize: $OUT"; fi
  fi
  if [ $gate_hosts = 1 ]; then
    hosts_secret_set secrets-hosts-unfinalized
    if [ "$RC" != 0 ] && [[ $OUT == *"upgrade floor is $old_minor"* ]] && [[ $OUT == *"cluster upgrade finalize"* ]]; then
      pass "with every node new a URL with several hosts is refused, naming the floor ($old_minor) and \`cluster upgrade finalize\`"
    else fail "with every node new a URL with several hosts: exit $RC, want the floor $old_minor and finalize: $OUT"; fi
  fi
  if [ $gate_rewrite = 1 ]; then no_second_write "before the finalize"; fi
  if [ $gate_incarnations = 1 ]; then incarnations_new; fi
  if [ $gate_restore_wait = 1 ]; then restore_wait_new; fi
  if [ $gate_move_ids = 1 ]; then
    move_twice ids-before
    if [ "$MV1|$MV2|$MVKEYS" = "0|0|mv-nobody " ]; then
      pass "before the finalize, two moves exit 0 and leave the key without an id"
    else fail "before the finalize, two moves: exit $MV1 and $MV2, keys '$MVKEYS' (want 0, 0, 'mv-nobody ')"; fi
  fi
  if [ $gate_removed = 1 ]; then
    req_retry 30 POST a /actor/t/rm1/durable
    run_cli removed-delete new actor delete --app "$APP" --bucket "$BUCKET" t/rm1
    # Released, and an entry would have been written by now.
    sleep $((idle_secs + 8))
    if [ "$RC" = 0 ] && [ -z "$(bucket_keys state/mv/test/ended/)" ] \
        && [ -n "$(bucket_keys state/mv/test/owners/t/rm1)" ]; then
      pass "before the finalize, a delete writes no ended entry and its record stays"
    else fail "before the finalize, the delete of t/rm1: exit $RC, ended keys '$(bucket_keys state/mv/test/ended/)' (want none), record '$(bucket_keys state/mv/test/owners/t/rm1)': $OUT"; fi
  fi
  if [ $gate_protected = 1 ]; then
    protected_name protected-before before
    if [ "$PN|$PN2" = "0|0|0|0" ] && [ "$PN1" -ge 3 ]; then
      pass "before the finalize, an immutable name's prefix dropped then its bytes changed is accepted (0.13.1's check), and all $PN1 indexes are of the first form"
    else fail "before the finalize, the three assets deploys: exits '$PN', indexes of the first form $PN1, of the second $PN2 (want 0|0|0, at least 3, 0): $OUT"; fi
  fi
  # Without the keys a fan wakes beside its feed: the control of what the
  # keys change.
  beside=""
  for k in 1 2 3 4; do
    pair_wake "plain-$k" a
    if [ "$FEED_ON" = a ] && [ "$FAN_ON" = a ]; then beside="plain-$k"; break; fi
    note "without the keys: feed/plain-$k woke on '$FEED_ON', fan/plain-$k on '$FAN_ON'"
  done
  if [ -n "$beside" ]; then pass "without the keys, fan/$beside woke on a, beside feed/$beside"
  else fail "without the keys, no fan woke on a beside its feed in 4 pairs"; fi

  begin finalize
  run_cli finalize-dry new cluster upgrade finalize --bucket "$BUCKET" --app "$APP"
  if [ "$RC" = 2 ] && [[ $(upgrade_state) == "finalize pending|$old_minor|"* ]]; then
    pass "cluster upgrade finalize without --yes writes nothing (exit 2): $OUT"
  else fail "cluster upgrade finalize without --yes: exit $RC, then '$(upgrade_state)': $OUT"; fi
  run_cli finalize new cluster upgrade finalize --bucket "$BUCKET" --app "$APP" --yes
  if [ "$RC" = 0 ]; then pass "cluster upgrade finalize (exit 0): $OUT"
  else fail "cluster upgrade finalize with every node new: exit $RC: $OUT"; fi
  finalized=0
  up=$(upgrade_state)
  if [[ $up == "one version|$new_minor|"* ]]; then pass "cluster upgrade status: one version, floor $new_minor ($up)"; finalized=1
  else fail "cluster upgrade status after the finalize: '$up' (want one version, floor $new_minor)"; fi
  if [ $gate_move_ids = 1 ] && [ $finalized = 1 ]; then
    move_twice ids-after
    if [ "$MV1|$MV2" = "0|0" ] && [[ $MVKEYS =~ ^mv-nobody\.[0-9a-f]{16}\ $ ]]; then
      pass "after the finalize, two moves exit 0 and leave one key with an id ($MVKEYS)"
    else fail "after the finalize, two moves: exit $MV1 and $MV2, keys '$MVKEYS' (want 0, 0, one 'mv-nobody.<id>')"; fi
  fi
  if [ $gate_removed = 1 ] && [ $finalized = 1 ]; then
    run_cli removed-backfill new cluster records backfill --app "$APP" --bucket "$BUCKET" --age-ms-for-tests 1000 --yes
    # The record unwritten for the age (45 s), then a pass (every 45 s here).
    removed_by=$((SECONDS + 180))
    while [ -n "$(bucket_keys state/mv/test/owners/t/rm1)" ] && [ $SECONDS -lt $removed_by ]; do sleep 2; done
    if [ "$RC" = 0 ] && [ -z "$(bucket_keys state/mv/test/owners/t/rm1)" ] \
        && [ -z "$(bucket_keys state/mv/test/actors/t/rm1/)" ]; then
      pass "after the finalize, t/rm1 (deleted before it) is found by the backfill and removed"
    else fail "after the finalize, t/rm1: backfill exit $RC, record '$(bucket_keys state/mv/test/owners/t/rm1)', history '$(bucket_keys state/mv/test/actors/t/rm1/)' (want none): $OUT"; fi
    # Created again above the floor only once removed: a record that stays
    # goes on from its own generation, whatever the floor (ADR 0045), and
    # the line above has failed already.
    if [ -z "$(bucket_keys state/mv/test/owners/t/rm1)" ]; then
      rm_floor=$(bucket_line state/mv/test/generation-floor 2)
      req_retry 30 POST a /actor/t/rm1/durable
      rm_gen=$(bucket_line state/mv/test/owners/t/rm1 3)
      if [ "$RS|$(printf %s "$RB" | tr -d ' \n')" = "200|1" ] && [ "${rm_gen:-0}" -gt "${rm_floor:-0}" ]; then
        pass "the removed t/rm1 is created again at generation $rm_gen, above the floor $rm_floor"
      else fail "t/rm1 created again: $RS '$RB', generation '$rm_gen', floor '$rm_floor' (want 200 1, above the floor)"; fi
    else note "t/rm1 was not removed: its creation again is not checked"; fi
  fi
  if [ $gate_protected = 1 ] && [ $finalized = 1 ]; then
    protected_name protected-after after
    if [[ $PN == "0|0|"[1-9]* ]] && [[ $OUT == *'immutable asset "static/after.js" changed contents'* ]] && [ "$PN2" -ge 1 ]; then
      pass "after the finalize, the name keeps its bytes across the deploy that dropped its prefix: refused ($OUT), carried in $PN2 second-form index(es)"
    else fail "after the finalize, the three assets deploys: exits '$PN', $PN2 second-form indexes (want 0|0|non-zero, at least 1): $OUT"; fi
  fi
  # The old CLI is judged in its own step from here on.
  status_clis=new

  # The floor is raised and nothing behind it is written yet: a node of the
  # old release reads every manifest, and must stop on the floor alone.
  phase=old-node
  begin "returning-$old_short-floor"
  old_node_returns "after the finalize, before the gated deploy" floor
  check_all

  # ---------------------------------------------------------------- a level that comes back
  # ADR 0046, above the floor: tenures acquired now are tended. One more
  # swap of a node that such a tenure names as its witness, under writes:
  # that witness drains, stops and serves again, and the tenure gets its
  # level back, resumed on it or on another its owner writes into the
  # record. Either moves a counter that stayed at zero before the finalize.
  if [ $gate_rewrite = 1 ] && held_early && [ $finalized = 1 ]; then
    phase=gate
    begin level-back
    # Every node reads the floor again within the 10 s its gate stands.
    sleep 12
    held_prefix=back
    for k in 1 2 3 4 5 6; do req_retry 20 POST a "/actor/t/back-$k/durable"; done
    back=""
    for k in 1 2 3 4 5 6; do
      t=$(held_tenure "back-$k")
      [ -z "$t" ] || { back="back-$k $t"; break; }
    done
    if [ -z "$back" ]; then fail "after the finalize no tenure of the peer-held class named a witness in 6 actors"
    else
      read -r back_name back_holder back_generation back_witness <<< "$back"
      # Nothing restarts: the counters read are the holder's own, before
      # and after. The witness drains under writes: it refuses the
      # tenure's next write, the level ends, and the holder, which sees it
      # draining, writes its record again once the tenure is 10 s old.
      back_before=$(levels_back "$back_holder")
      held_writes_start "$back_witness"
      new cluster drain "$back_witness" --bucket "$BUCKET" >/dev/null || fail "drain $back_witness refused"
      # This tenure's own record must say so: the same holder at the same
      # generation, no longer naming the node that drains (another, or
      # none), beside its holder's counters. The six actors are all
      # written to, so the counters alone could be another's.
      deadline=$((SECONDS + 120)); back_now=""; back_after=$back_before
      while [ $SECONDS -lt $deadline ]; do
        back_now=$(held_record "$back_name"); back_after=$(levels_back "$back_holder")
        if [ "${back_now% *}" = "$back_holder $back_generation" ] && [ "${back_now##* }" != "$back_witness" ] \
          && [ "$back_after" -gt "$back_before" ]; then break; fi
        sleep 2
      done
      held_writes_stop
      if [ "${back_now% *}" = "$back_holder $back_generation" ] && [ "${back_now##* }" != "$back_witness" ] \
        && [ "$back_after" -gt "$back_before" ]; then
        pass "above the floor a tenure whose witness drained had its record written again, with no release: t/$back_name@$back_generation on $back_holder named $back_witness, now names ${back_now##* } ($back_holder's resumed levels and second writes: $back_before -> $back_after)"
      else fail "above the floor t/$back_name@$back_generation on $back_holder, witness $back_witness draining: within 120 s its record reads '${back_now:-not held}' (holder generation witness) and its holder's resumed levels and second writes went $back_before -> $back_after"; fi
      note "the counters that moved on $back_holder: $(curl -s "http://127.0.0.1:${mport[$back_holder]}/metrics" | grep '^wasmkeep_witness_\(rewrites\|resumes\)' | grep -v ' 0$' | tr '\n' ' ' || true)"
      new cluster undrain "$back_witness" --bucket "$BUCKET" >/dev/null 2>&1 || fail "undrain $back_witness refused"
      wait_state "$back_witness" serving 60 || true
    fi
    held_prefix=roll
    check_all
    retries
  fi
  retries

  # Manifest 8 after the finalize: gated until now beside v0.8.1; beside
  # v0.9.x a format of the floor already in force, deployed here on the
  # finalized cluster so that the older release below meets it.
  phase=gate
  if [ $gate_manifest = 1 ]; then begin gated-deploy; else begin deploy-keys; fi
  gated=0
  before=$(current); marks=$(log_marks)
  run_cli deploy-keys new deploy --project "$run/project/keys" --bucket "$BUCKET" --yes
  after=$(current)
  # With the counter's class peer-held from the start its manifest is 9.
  keys_format=8; ! held_early || keys_format=9
  if [ $finalized = 1 ] && [ "$RC" = 0 ] && [ "${after#* }" = $keys_format ] && [ "$after" != "$before" ]; then
    pass "after the finalize the same deploy is accepted, in manifest format $keys_format: $(tail -n 1 "$run/deploy-keys.txt")"; gated=1
  else fail "the deploy with apart-from and spread after the finalize: exit $RC, current '$before' -> '$after': $OUT"; fi
  note "the plan of the gated deploy: $(grep -v '^ *$' "$run/deploy-keys.txt" | head -12 | tr '\n' '|' | cut -c1-600)"
  if [ $gated = 1 ]; then wait_running "${after% *}" 90 "$marks" || true; else sleep 8; fi
  # Placement follows the keys: a fan no longer wakes beside its feed.
  sent_before=$(metric a wasmkeep_placement_apart_total 'outcome="sent"')
  apart=0; together=""
  for k in 1 2 3 4; do
    pair_wake "kept-$k" a
    if [ "$FEED_ON" != a ]; then note "with the keys: feed/kept-$k woke on '$FEED_ON', not a"; continue; fi
    if [ -n "$FAN_ON" ] && [ "$FAN_ON" != a ] && [ "$(holder "fan/kept-$k")" = "$FAN_ON" ]; then apart=$((apart + 1))
    else together="$together fan/kept-$k@'$FAN_ON'"; fi
  done
  sent_after=$(metric a wasmkeep_placement_apart_total 'outcome="sent"')
  if [ $gated = 1 ] && [ $apart -gt 0 ] && [ -z "$together" ] && [ "$sent_after" -gt "$sent_before" ]; then
    pass "placement follows the keys: $apart fans woken through a, which held their feeds, ran on another node (a's apart wake-ups sent on: $sent_before -> $sent_after)"
  else fail "placement after the gated deploy: $apart fans apart from their feed on a; beside it:${together:- none}; a's sent $sent_before -> $sent_after"; fi
  check_all
  retries

  # ---------------------------------------------------------------- writes held by a peer
  # ADR 0046: after the finalize, the counter's class deployed `peer-held`
  # (manifest 9) is accepted; a new tenure of it names a witness, and the
  # counter keeps every acknowledged write.
  if [ $gate_peer_held = 1 ]; then
    phase=gate
    begin peer-held-deploy
    before=$(current); marks=$(log_marks)
    run_cli deploy-held new deploy --project "$run/project/held" --bucket "$BUCKET" --yes
    after=$(current)
    if [ $finalized = 1 ] && [ "$RC" = 0 ] && [ "${after#* }" = 9 ] && [ "$after" != "$before" ]; then
      pass "after the finalize the peer-held deploy is accepted, in manifest format 9: $(tail -n 1 "$run/deploy-held.txt")"
    else fail "the peer-held deploy after the finalize: exit $RC, current '$before' -> '$after': $OUT"; fi
    note "the plan of the peer-held deploy: $(grep -v '^ *$' "$run/deploy-held.txt" | head -12 | tr '\n' '|' | cut -c1-600)"
    if [ "$after" != "$before" ] && [ -n "$after" ]; then wait_running "${after% *}" 90 "$marks" || true; else sleep 8; fi
    named=""
    for k in 1 2 3; do
      req_retry 20 POST a "/actor/t/held-$k/durable"
      rec=$(s3obj "state/$APP/owners/t/held-$k")
      w=$(printf '%s\n' "$rec" | sed -n 's/^witness \([^ -][^ ]*\) .*/\1/p')
      if [ "$RS" = 200 ] && [ "$(printf '%s\n' "$rec" | head -1)" = "wasmkeep-owner 3" ] && [ -n "$w" ]; then
        named="t/held-$k on ${RNODE}, witness $w"; break
      fi
      note "t/held-$k: $RS '$RB' on ${RNODE}; its record: $(printf '%s' "$rec" | tr '\n' ' ')"
    done
    if [ -n "$named" ]; then pass "a new tenure of the peer-held class names a witness: $named"
    else fail "no new tenure of the peer-held class named a witness in 3 actors"; fi
    note "witness metrics: $(for n in "${NODES[@]}"; do printf '%s ' "$n:$(metric "$n" wasmkeep_witness_bytes)B"; done)"
    check_all
    retries
    phase="old-node"
    begin "returning-$old_short-peer-held"
    # A node of 0.11 reads the current manifest before the floor: with
    # manifest 9 current it stops on the manifest, never serving (it was
    # shown above to stop on the floor before the deploy).
    old_node_returns "after the peer-held deploy" manifest
    check_all
    retries
  fi

  # ---------------------------------------------------------------- connections
  # ADR 0032: after the finalize, a deploy with a connection is accepted in
  # manifest format 10 when the new side carries the connector, and a
  # returning old node stops on that manifest, never ready; without the
  # connector it is still refused, naming the release that carries it.
  if [ $gate_connect = 1 ]; then
    phase=gate
    begin connection-deploy
    if [ "$connector" = enabled ]; then
      before=$(current)
      run_cli deploy-connection new deploy --project "$run/project/connection" --bucket "$BUCKET" --yes
      after=$(current)
      if [ $finalized = 1 ] && [ "$RC" = 0 ] && [ "${after#* }" = 10 ] && [ "$after" != "$before" ]; then
        pass "after the finalize the connection deploy is accepted, in manifest format 10"
      else fail "the connection deploy after the finalize: exit $RC, current '$before' -> '$after': $OUT"; fi
      check_all
      retries
      phase="old-node"
      begin "returning-$old_short-connection"
      old_node_returns "after the connection deploy" manifest
      check_all
      retries
    else
      connection_refused deploy-connection-finalized
      if [[ $OUT == *"does not carry connections"* ]] && [[ $OUT == *"arrive with WasmKeep"* ]]; then
        pass "connector absent: after the finalize the connection deploy is refused, naming the release that carries it"
      else fail "connector absent: after the finalize the connection deploy's refusal does not name the release: $OUT"; fi
    fi
  fi

  # ADR 0032, section 4: after the finalize at 0.14, a deploy with a Redis
  # connection is accepted.
  if [ $gate_redis = 1 ]; then
    phase=gate
    begin redis-deploy
    before=$(current)
    run_cli deploy-redis new deploy --project "$run/project/redis" --bucket "$BUCKET" --yes
    after=$(current)
    if [ $finalized = 1 ] && [ "$RC" = 0 ] && [ "${after#* }" = 10 ] && [ "$after" != "$before" ]; then
      pass "after the finalize the redis deploy is accepted, in manifest format 10"
    else fail "the redis deploy after the finalize: exit $RC, current '$before' -> '$after': $OUT"; fi
    check_all
    retries
  fi
  # ADR 0032, section 4: after the finalize at 0.15, a deploy with a MySQL
  # connection is accepted.
  if [ $gate_mysql = 1 ]; then
    phase=gate
    begin mysql-deploy
    before=$(current)
    run_cli deploy-mysql new deploy --project "$run/project/mysql" --bucket "$BUCKET" --yes
    after=$(current)
    if [ $finalized = 1 ] && [ "$RC" = 0 ] && [ "${after#* }" = 10 ] && [ "$after" != "$before" ]; then
      pass "after the finalize the mysql deploy is accepted, in manifest format 10"
    else fail "the mysql deploy after the finalize: exit $RC, current '$before' -> '$after': $OUT"; fi
    check_all
    retries
  fi
  # ADR 0032, section 4: after the finalize at 0.15, a deploy with a NATS
  # connection is accepted.
  if [ $gate_nats = 1 ]; then
    phase=gate
    begin nats-deploy
    before=$(current)
    run_cli deploy-nats new deploy --project "$run/project/nats" --bucket "$BUCKET" --yes
    after=$(current)
    if [ $finalized = 1 ] && [ "$RC" = 0 ] && [ "${after#* }" = 10 ] && [ "$after" != "$before" ]; then
      pass "after the finalize the nats deploy is accepted, in manifest format 10"
    else fail "the nats deploy after the finalize: exit $RC, current '$before' -> '$after': $OUT"; fi
    check_all
    retries
  fi
  # ADR 0032, section 6: after the finalize at 0.15, a deploy whose
  # postgres connection sets `transaction-timeout-ms` is accepted.
  if [ $gate_pgtx = 1 ]; then
    phase=gate
    begin pgtx-deploy
    before=$(current)
    run_cli deploy-pgtx new deploy --project "$run/project/pgtx" --bucket "$BUCKET" --yes
    after=$(current)
    if [ $finalized = 1 ] && [ "$RC" = 0 ] && [ "${after#* }" = 10 ] && [ "$after" != "$before" ]; then
      pass "after the finalize the transaction-timeout-ms deploy is accepted, in manifest format 10"
    else fail "the transaction-timeout-ms deploy after the finalize: exit $RC, current '$before' -> '$after': $OUT"; fi
    check_all
    retries
  fi
  # ADR 0055, section 10: after the finalize at 0.16, a deploy whose
  # connection states `pool-total` is accepted, and every live node of the
  # app shows a claim for it.
  if [ $gate_pooltotal = 1 ]; then
    phase=gate
    begin pooltotal-deploy
    before=$(current)
    run_cli deploy-pooltotal new deploy --project "$run/project/pooltotal" --bucket "$BUCKET" --yes
    after=$(current)
    if [ $finalized = 1 ] && [ "$RC" = 0 ] && [ "$after" != "$before" ]; then
      pass "after the finalize the pool-total deploy is accepted"
    else fail "the pool-total deploy after the finalize: exit $RC, current '$before' -> '$after': $OUT"; fi
    claims=""
    for _ in $(seq 1 60); do
      claims=$(pool_claims)
      if [ -n "$claims" ] && [[ $claims != *null* ]] && [ "$(wc -w <<<"$claims")" -ge 3 ]; then break; fi
      sleep 0.5
    done
    if [ -n "$claims" ] && [[ $claims != *null* ]] && [ "$(wc -w <<<"$claims")" -ge 3 ]; then
      sum=0; for n in $claims; do sum=$((sum + n)); done
      if [ "$sum" -le 8 ]; then pass "every live node shows a claim for main ($claims), summing to $sum of 8"
      else fail "the claims for main sum to $sum, above the total of 8: $claims"; fi
    else fail "not every live node shows a claim for main after the pool-total deploy: '$claims'"; fi
    check_all
    retries
  fi
  # ADR 0032, amendment of 2026-12-15: check the list in the manifest
  # and wait for every node to run that very version.
  if [ $gate_allowconnection = 1 ]; then
    phase=gate
    begin allowconnection-deploy
    before=$(current); marks=$(log_marks)
    run_cli deploy-allowconnection new deploy --project "$run/project/allowconnection" --bucket "$BUCKET" --yes
    after=$(current)
    if [ $finalized = 1 ] && [ "$RC" = 0 ] && [ "${after#* }" = 10 ] && [ "$after" != "$before" ]; then
      pass "after the finalize the allow-connection deploy is accepted in manifest format 10"
      binding=$(s3obj "apps/$APP/${after% *}/manifest" | grep '^connection main ')
      if [[ $binding == "connection main postgres "*" t allow-connection=10.0.1.0/24" ]] \
          && wait_running "${after% *}" 90 "$marks"; then
        pass "every node runs ${after% *} with main narrowed to 10.0.1.0/24"
      else fail "not every node runs ${after% *} with main narrowed to 10.0.1.0/24: '$binding'"; fi
    else fail "the allow-connection deploy after the finalize: exit $RC, current '$before' -> '$after': $OUT"; fi
    check_all
    retries
  fi
  # ADR 0032, amendment of 2026-12-12: after the finalize at 0.15, a URL
  # with several hosts is sealed.
  if [ $gate_hosts = 1 ]; then
    phase=gate
    begin hosts-secret
    hosts_secret_set secrets-hosts-finalized
    if [ $finalized = 1 ] && [ "$RC" = 0 ]; then pass "after the finalize a URL with several hosts is sealed"
    else fail "a URL with several hosts after the finalize: exit $RC: $OUT"; fi
  fi

  # ---------------------------------------------------------------- the returning old node, again
  # The gated format is written: the same, on a manifest it cannot read.
  # A node of v0.9.x reads manifest 8, and was shown above to stop on the
  # floor: nothing it cannot read is written by 0.10.
  phase=old-node
  if [ $gate_manifest = 1 ]; then
    begin "returning-$old_short-format"
    old_node_returns "after the gated deploy" manifest
    check_all
    retries
  fi
  # ADR 0043, section 8, 4, second half: a release that reads no floor
  # (0.8.0), or two minor versions below the new side (0.8.1, 0.10.1).
  # It stops on manifest 8 while that is the gated format (0.8.x), on
  # manifest 9 once that is current (beside v0.11.x), else on the floor.
  if [ -n "$older_bin" ]; then
    begin "returning-$older_short-format"
    if [ $gate_manifest = 1 ] || [ $gate_peer_held = 1 ]; then older_reason=manifest; else older_reason=floor; fi
    old_node_returns "after the gated deploy" "$older_reason" "$older_bin"
    check_all
    retries
  else
    note "no release from before the floor is started (MIXED_VERSION_OLDER_VERSION)"
  fi

  # ---------------------------------------------------------------- the old CLI, finalized cluster
  # ADR 0043, section 8, 8: each command works, and what it wrote is read
  # rightly by the new nodes, or it is refused with a message and changes
  # nothing. The deploy comes last: it may replace the gated version.
  phase="cli-skew"
  begin "cli-$old_short-finalized"
  run_cli old-status old cluster status --bucket "$BUCKET"
  if ! old_cli_refused "cluster status" "$older_cli"; then
    if grep -q '^3 of 3 nodes live' "$run/old-status.txt"; then pass "$old_short CLI cluster status on the finalized cluster: 3 of 3 nodes live"
    else fail "$old_short CLI cluster status on the finalized cluster: exit 0 without the three live nodes: $OUT"; fi
  fi
  printf 'old-finalized\n' > "$run/secret-4.in"
  RUN_STDIN="$run/secret-4.in" run_cli old-secrets old secrets set --app "$APP" --bucket "$BUCKET" \
    --key "$run/etc/secrets.key" --class t MV_SECRET4
  if old_cli_refused "secrets set" "$older_cli"; then
    sleep 8
    req_retry 20 GET a "/actor/t/at-a/env?name=MV_SECRET4"
    if [ "$RS" = 200 ] && [[ $RB != old-finalized* ]]; then pass "the refused secrets set sealed nothing (MV_SECRET4 reads '$RB')"
    else fail "after the refused secrets set, MV_SECRET4 reads: $RS '$RB'"; fi
  else
    pass "$old_short CLI secrets set MV_SECRET4 on the finalized cluster"; sealed[MV_SECRET4]="old-finalized|$old_short"
    sleep 8
  fi
  check_sealed
  run_cli old-drain old cluster drain b --bucket "$BUCKET"
  if old_cli_refused "cluster drain" "$older_cli"; then
    if wait_state b serving 10; then pass "the refused drain changed nothing: b is serving"; fi
  else
    if wait_state b drained 90; then pass "$old_short CLI cluster drain b on the finalized cluster"; fi
    run_cli old-undrain old cluster undrain b --bucket "$BUCKET"
    if [ "$RC" = 0 ] && wait_state b serving 60; then pass "$old_short CLI cluster undrain b"
    else
      fail "$old_short CLI cluster undrain b: exit $RC: $OUT"
      new cluster undrain b --bucket "$BUCKET" >/dev/null 2>&1; wait_state b serving 60 || true
    fi
  fi
  # A backup by the new CLI now carries the app's floor (run format 2). The
  # old CLI must refuse that archive and add no run to it: nothing there is
  # removed or rewritten, and what it leaves is at most the `started` record
  # of the run it gave up (0.8.1 writes it before it reads the last run's
  # format), which the new CLI reads past.
  # From v0.9.x the app was born with a floor, so every run of both
  # archives is of format 2 already, which the old CLI reads: its run into
  # the new CLI's archive, now carrying the floor of the new minor
  # version, works or is refused with the floor's message and completes
  # nothing, and the new CLI adds a run after it.
  backup_by new new backup-new-finalized
  if [ $gate_manifest = 0 ]; then
    if [ "$RC" = 0 ]; then pass "new CLI backup create after the finalize: $(tail -n 1 "$run/backup-new-finalized.txt")"
    else fail "new CLI backup create after the finalize: exit $RC: $OUT"; fi
    archive_list new "$run/archive-new-before.txt"
    backup_by old new backup-old-floor
    archive_list new "$run/archive-new-after.txt"
    archive_diff "$run/archive-new-before.txt" "$run/archive-new-after.txt"
    # With manifest 9 current (from 0.12), the old CLI cannot read it.
    if old_cli_refused "backup create (the new CLI's archive)" "invalid deploy manifest|$older_cli"; then
      if [ "$GONE" = 0 ] && [ "$COMPLETED" = 0 ]; then pass "the refused backup completed no run in that archive and touched nothing there"
      else fail "the refused backup left that archive with $GONE objects removed or rewritten, $COMPLETED \`complete\` or \`latest\`"; fi
    elif [ "$RC" = 0 ] && [ "$COMPLETED" -gt 0 ]; then
      pass "$old_short CLI backup create into the new CLI's archive, after a run carrying the floor $new_minor: $(tail -n 1 "$run/backup-old-floor.txt")"
    else fail "$old_short CLI backup create into the new CLI's archive: exit $RC, $COMPLETED \`complete\` or \`latest\` written: $OUT"; fi
    backup_by new new backup-new-after-old
    if [ "$RC" = 0 ]; then pass "new CLI backup create into that archive after the $old_short CLI's run: $(tail -n 1 "$run/backup-new-after-old.txt")"
    else fail "new CLI backup create into that archive after the $old_short CLI's run: exit $RC: $OUT"; fi
  elif [ "$RC" = 0 ] && grep -q 'backup format 2' "$run/backup-new-finalized.txt"; then
    pass "new CLI backup create after the finalize: a run of backup format 2 in the archive of the mixed run"
    archive_list new "$run/archive-new-before.txt"
    backup_by old new backup-old-format2
    archive_list new "$run/archive-new-after.txt"
    archive_diff "$run/archive-new-before.txt" "$run/archive-new-after.txt"
    if [ "$RC" != 0 ] && [[ $OUT =~ unknown\ or\ inconsistent\ backup\ format|$older_cli ]]; then
      pass "$old_short CLI backup create into the archive holding a format 2 run is refused (exit $RC): $OUT"
    else fail "$old_short CLI backup create into the archive holding a format 2 run: exit $RC: $OUT"; fi
    if [ -s "$run/archive-new-before.txt" ] && [ "$GONE" = 0 ] && [ "$COMPLETED" = 0 ] && [ "$ADDED" = "$STARTED" ] && [ "$ADDED" -le 1 ]; then
      pass "the refused backup added no run to that archive: of $(wc -l < "$run/archive-new-before.txt") objects none removed or rewritten, $ADDED added (the \`started\` record of the run it gave up)"
    else
      fail "the archive holding a format 2 run after the refused backup: $GONE objects removed or rewritten, $ADDED added ($STARTED \`started\` records, $COMPLETED \`complete\` or \`latest\`): $(comm -13 "$run/archive-new-before.txt" "$run/archive-new-after.txt" | head -3 | tr '\n\t' ' |')"
    fi
    backup_by new new backup-new-after-refusal
    if [ "$RC" = 0 ]; then pass "new CLI backup create into that archive after the refusal: $(tail -n 1 "$run/backup-new-after-refusal.txt")"
    else fail "new CLI backup create into that archive after the $old_short CLI's refused run: exit $RC: $OUT"; fi
  else fail "new CLI backup create after the finalize: exit $RC, no run of backup format 2 to try the $old_short CLI on: $OUT"; fi
  # Its own archive, with runs of format 1 only: the app's current manifest
  # is what it cannot read, and it stops part-way through a run. That run
  # must not be completed nor anything before it touched, and the new CLI
  # must still read that archive and add a run to it.
  archive_list old "$run/archive-old-before.txt"
  backup_by old old backup-old-finalized
  archive_list old "$run/archive-old-after.txt"
  archive_diff "$run/archive-old-before.txt" "$run/archive-old-after.txt"
  if old_cli_refused "backup create (its own archive)" "invalid deploy manifest|$older_cli"; then
    if [ -s "$run/archive-old-before.txt" ] && [ "$GONE" = 0 ] && [ "$COMPLETED" = 0 ]; then
      pass "the refused backup completed no run in its own archive: of $(wc -l < "$run/archive-old-before.txt") objects none removed or rewritten, $ADDED added for a run without a \`complete\` record"
    else
      fail "the $old_short CLI's own archive after its refused backup: $GONE objects removed or rewritten, $ADDED added, $COMPLETED \`complete\` or \`latest\`"
    fi
  else
    pass "$old_short CLI backup create of the finalized app into its own archive: $(tail -n 1 "$run/backup-old-finalized.txt")"
  fi
  backup_by new old backup-new-into-old
  if [ "$RC" = 0 ]; then pass "new CLI backup create into the $old_short CLI's archive after that: $(tail -n 1 "$run/backup-new-into-old.txt")"
  else fail "new CLI backup create into the $old_short CLI's archive: exit $RC: $OUT"; fi
  before=$(current)
  run_cli old-deploy old deploy --no-project --app "$APP" --bucket "$BUCKET" \
    --actor "t=$test_actor" "${own[@]}" \
    --actor "room=$new_room" --actor "pusher=$new_room" --actor "edge=$new_room" \
    --actor "directory=$new_room" --actor "relay=$new_room" "${held_flag[@]}"
  after=$(current)
  if old_cli_refused "deploy" "unreadable [0-9a-f]+/manifest|$older_cli"; then
    if [ -n "$before" ] && [ "$after" = "$before" ]; then pass "the refused deploy changed nothing (current $after)"
    else fail "the $old_short CLI's refused deploy changed the current version: '$before' -> '$after'"; fi
  else
    note "$old_short CLI deploy on the finalized cluster was accepted: current '$before' -> '$after'; the checks below read it"
    sleep 8
  fi
  check_status
  check_counter
  check_calls
  check_secrets
  publish 2
  check_room "after the $old_short CLI's commands"
  retries

  # ---------------------------------------------------------------- the skew check, a started node
  # ADR 0043, section 5: a node of minor version N refuses to start while
  # a live node of its app runs a version outside N-1 to N+1, writes no
  # lease, names that node and reports not ready. Node x's heartbeat, two
  # minor versions below the new side, is written for the side app (and
  # kept fresh) while node d (new) starts into it.
  phase=skew
  begin skew-two-minors
  # The side app, deployed by the old CLI: a node waits for a first deploy
  # before its start checks.
  run_cli side-deploy old deploy --no-project --app "$SIDE_APP" --bucket "$BUCKET" --actor "t=$test_actor"
  [ "$RC" = 0 ] || fail "$old_short CLI deploy of $SIDE_APP: exit $RC: $OUT"
  skew_version=${new_minor%.*}.$(( ${new_minor#*.} - 2 )).0
  ( while :; do put_lease x live "$(now_ms)" "$skew_version" "$SIDE_APP"; sleep 1; done ) &
  bg_pid=$!
  sleep 2
  touch "$run/d.log"; log_from=$(( $(wc -l < "$run/d.log") + 1 ))
  start_side "$new_bin"
  t0=$SECONDS; answered=""
  while [ $((SECONDS - t0)) -lt 40 ]; do
    code=$(curl -s -m 2 -o /dev/null -w '%{http_code}' "http://127.0.0.1:${port[d]}/_wasmkeep/ready" || true)
    [ "$code" != 200 ] || answered="ready@$((SECONDS - t0))s"
    kill -0 "${pid[d]}" 2>/dev/null || break
    sleep 0.5
  done
  said=$(tail -n +"$log_from" "$run/d.log" | grep -F "node \`x\` runs \`$skew_version\`" | head -1 | cut -c1-400)
  if [ -z "$answered" ] && [ -n "$said" ]; then
    pass "node d (new) beside a live node of $skew_version is never ready, and names it: $said"
  else
    fail "node d (new) beside a live node x of $skew_version: ${answered:-never ready}, $( [ -n "$said" ] && echo 'named x' || echo 'x not named'): $(tail -n +"$log_from" "$run/d.log" | tail -n 3 | tr '\n' ' ' | cut -c1-400)"
  fi
  if [ -z "$(s3obj nodes/d)" ]; then pass "node d wrote no lease"
  else fail "node d wrote a lease beside x ($skew_version): $(s3obj nodes/d | head -3 | tr '\n' ' ')"; fi
  if kill -0 "${pid[d]}" 2>/dev/null; then stop_node d; else wait "${pid[d]}" 2>/dev/null || true; pid[d]=; fi
  kill "$bg_pid" 2>/dev/null || true; wait "$bg_pid" 2>/dev/null || true; bg_pid=
  del_obj nodes/x
  del_obj nodes/d

  # ---------------------------------------------------------------- the finalize with no live node
  # ADR 0043, section 4 and "Not settled" 10 (from 0.9.2): with every
  # node of an app stopped, `finalize` is accepted only when every lease
  # the app's nodes left is released and names the new version or a
  # later one. The side app runs on node d of $old_short, then of the new
  # version; each is stopped cleanly before the finalize.
  phase=gate
  begin finalize-no-live-node
  side_ok=1
  for b in "$old_bin" "$new_bin"; do
    start_side "$b"
    # Ready, and no actor woken: no ownership record names d, so that
    # `cluster forget` may remove its lease at the end.
    if wait_ready d 90; then pass "node d ($(label "$b")) ready on $SIDE_APP"
    else side_ok=0; fi
    stop_node d
    [ "$(s3obj nodes/d | sed -n 2p | cut -d' ' -f1)" = released ] \
      || fail "node d's lease after its stop: '$(s3obj nodes/d | head -2 | tr '\n' ' ')' (want released)"
    if [ "$b" = "$old_bin" ]; then
      # Released, of $old_short: refused, naming it and the way out.
      run_cli side-finalize-old new cluster upgrade finalize --bucket "$BUCKET" --app "$SIDE_APP" --yes
      if [ "$RC" != 0 ] && [[ $OUT == *"no node of this app is live"* ]] && [[ $OUT == *"d ($old_label)"* ]] \
        && [[ $(side_state) == *"|$old_minor" ]]; then
        pass "cluster upgrade finalize of $SIDE_APP with its only node stopped on $old_short is refused, naming it (exit $RC): $OUT"
      else fail "cluster upgrade finalize of $SIDE_APP after a stop on $old_short: exit $RC, then '$(side_state)': $OUT"; fi
    fi
  done
  run_cli side-finalize new cluster upgrade finalize --bucket "$BUCKET" --app "$SIDE_APP" --yes
  if [ $side_ok = 1 ] && [ "$RC" = 0 ] && [[ $(side_state) == *"|$new_minor" ]]; then
    pass "cluster upgrade finalize of $SIDE_APP with no node live, its node stopped on the new version (exit 0): $(side_state): $OUT"
  else fail "cluster upgrade finalize of $SIDE_APP with no node live, after a stop on the new version: exit $RC, then '$(side_state)': $OUT"; fi
  # Its node of $old_short now stops on the floor.
  log_from=$(( $(wc -l < "$run/d.log") + 1 ))
  start_side "$old_bin"; t0=$SECONDS; answered=""
  while [ $((SECONDS - t0)) -lt 60 ] && kill -0 "${pid[d]}" 2>/dev/null; do
    code=$(curl -s -m 2 -o /dev/null -w '%{http_code}' "http://127.0.0.1:${port[d]}/_wasmkeep/ready" || true)
    [ "$code" != 200 ] || answered="ready@$((SECONDS - t0))s"
    sleep 0.5
  done
  said=$(tail -n +"$log_from" "$run/d.log" | grep -E 'older than the floor|upgrade was finalized at' | head -1 | cut -c1-300)
  if [ -z "$answered" ] && [ -n "$said" ] && ! kill -0 "${pid[d]}" 2>/dev/null; then
    pass "node d ($old_short) started into the finalized $SIDE_APP stops itself on its floor: $said"
  else fail "node d ($old_short) started into the finalized $SIDE_APP: ${answered:-never ready}, $(tail -n +"$log_from" "$run/d.log" | tail -n 3 | tr '\n' ' ' | cut -c1-300)"; fi
  if kill -0 "${pid[d]}" 2>/dev/null; then stop_node d; else wait "${pid[d]}" 2>/dev/null; pid[d]=; fi
  # Its lease goes, so that the cluster lists its three nodes again.
  sleep 26
  run_cli side-forget new cluster forget d --bucket "$BUCKET"
  [ "$RC" = 0 ] || { fail "cluster forget d: exit $RC: $OUT"; del_obj nodes/d; }
  check_status
  check_counter

fi

# Below the floor, each poll reads the tombstone before current. Require
# two successful reads after readiness: the first is unconditional even
# with premature marker gating. No other client uses this app until delete.
marker_ready() {
  local code
  tail -n +"$1" "$run/moto.log" | awk -v path="/mixed-version/apps/$SIDE_APP/" '
    index($0, "GET " path "changed ") { gated=1 }
    index($0, "GET " path "current ") && /" 200 / { reads++ }
    END { exit gated || reads < 2 }' || return 1
  code=$(s3 "apps/$SIDE_APP/changed" --no-fail -o /dev/null -w '%{http_code}') || return 1
  [ "$code" = 404 ]
}
deleted_exit() {
  [ "$1" = 1 ] && tail -n +"$2" "$run/d.log" | grep -F 'the app was deleted (wasmkeep app delete)' >/dev/null
}

if [ $gate_marker = 1 ]; then
  # ---------------------------------------------------------------- a delete by the old CLI
  # ADR 0028, amendment of 2026-12-18: a node of 0.17 reads an app's
  # tombstone on its change marker only once the app's floor is 0.17. A
  # side app deployed by the old CLI has its floor at $old_minor, so node
  # d of the new side reads the tombstone every period, and a delete by
  # the old CLI, which writes no marker, stops it within a few seconds.
  phase=marker
  begin marker-old-delete
  SIDE_APP=mv/gone
  run_cli gone-deploy old deploy --no-project --app "$SIDE_APP" --bucket "$BUCKET" --actor "t=$test_actor"
  [ "$RC" = 0 ] || fail "$old_short CLI deploy of $SIDE_APP: exit $RC: $OUT"
  start_side "$new_bin"
  if wait_ready d 90; then
    req POST d /actor/t/kept/durable
    [ "$RS" = 200 ] || fail "t/kept on node d (new) in $SIDE_APP: $RS $RB"
    moto_from=$(( $(wc -l < "$run/moto.log") + 1 ))
    ready=0
    for _ in {1..60}; do
      if marker_ready "$moto_from"; then ready=1; break; fi
      sleep 0.25
    done
    if [ "$ready" != 1 ]; then
      fail "$SIDE_APP: expected repeated full reads and HTTP 404 for the change marker"
    else
      pass "$SIDE_APP polled twice with no change marker"
      log_from=$(( $(wc -l < "$run/d.log") + 1 ))
      old app delete --app "$SIDE_APP" --bucket "$BUCKET" --wait 60 > "$run/gone-delete.txt" 2>&1 &
      del_pid=$!
      t0=$SECONDS
      while [ $((SECONDS - t0)) -lt 30 ] && kill -0 "${pid[d]}" 2>/dev/null; do sleep 0.2; done
      took=$((SECONDS - t0))
      if ! kill -0 "${pid[d]}" 2>/dev/null && [ "$took" -le 10 ]; then
        wait "${pid[d]}"; RC=$?
        if deleted_exit "$RC" "$log_from"; then
          pass "node d (new) stopped ${took}s after the $old_short CLI's app delete began, with no marker"
        else fail "node d (new) exited unexpectedly (exit $RC, see d.log)"; fi
      else fail "node d (new) still served $SIDE_APP ${took}s after the $old_short CLI's app delete began"; fi
      wait "$del_pid"; RC=$?
      if [ "$RC" = 0 ]; then pass "$old_short CLI app delete of $SIDE_APP: $(tail -n 1 "$run/gone-delete.txt")"
      else fail "$old_short CLI app delete of $SIDE_APP: exit $RC: $(tr '\n' ' ' < "$run/gone-delete.txt" | cut -c1-400)"; fi
    fi
  fi
  if kill -0 "${pid[d]}" 2>/dev/null; then stop_node d; else wait "${pid[d]}" 2>/dev/null; pid[d]=; fi
  sleep 26
  run_cli gone-forget new cluster forget d --bucket "$BUCKET"
  [ "$RC" = 0 ] || { fail "cluster forget d: exit $RC: $OUT"; del_obj nodes/d; }
  SIDE_APP=mv/side
  check_status
fi

if [ $markers_required = 1 ]; then
  # ---------------------------------------------------------------- an uncleaned app
  # ADR 0045, section 6, as built in 0.11: node d of the new side refuses
  # an app whose generation floor does not say `markers none`, names
  # `wasmkeep cluster markers clean`, writes no live lease and cleans
  # nothing. The app ran on $old_short (an actor created there), and a
  # restore's marker, the only carrier of its actor's generation, is
  # left in it. From an old side of 0.11 the app got `markers none` at
  # its first node, so its generation floor is removed by hand: the app
  # as a dormant one last served before its markers were cleaned. After
  # the cleanup d serves it, and that actor starts above the removed
  # marker's number.
  phase=markers
  begin markers-refused
  SIDE_APP=mv/marks
  run_cli marks-deploy old deploy --no-project --app "$SIDE_APP" --bucket "$BUCKET" --actor "t=$test_actor"
  [ "$RC" = 0 ] || fail "$old_short CLI deploy of $SIDE_APP: exit $RC: $OUT"
  start_side "$old_bin"
  if wait_ready d 90; then
    req POST d /actor/t/ran/durable
    [ "$RS" = 200 ] || fail "t/ran on node d ($old_short) in $SIDE_APP: $RS $RB"
  fi
  stop_node d
  s3 "state/$SIDE_APP/leases/t/gone" -X PUT --data-binary $'wasmkeep-lease 2\n41\n' >/dev/null \
    || fail "writing a restore's marker for $SIDE_APP's t/gone to moto failed"
  del_obj "state/$SIDE_APP/generation-floor"
  run_cli marks-status new cluster upgrade status --bucket "$BUCKET" --app "$SIDE_APP" --json
  st=$(jq -r '.markers[0].state' "$run/marks-status.txt" 2>/dev/null)
  if [ "$RC" = 1 ] && [ "$st" = "not cleaned" ]; then pass "new CLI cluster upgrade status names $SIDE_APP not cleaned (exit 1)"
  else fail "new CLI cluster upgrade status of $SIDE_APP: exit $RC, '$st' (want not cleaned, exit 1): $OUT"; fi
  log_from=$(( $(wc -l < "$run/d.log") + 1 ))
  start_side "$new_bin"; t0=$SECONDS; answered=""
  while [ $((SECONDS - t0)) -lt 40 ] && kill -0 "${pid[d]}" 2>/dev/null; do
    code=$(curl -s -m 2 -o /dev/null -w '%{http_code}' "http://127.0.0.1:${port[d]}/_wasmkeep/ready" || true)
    [ "$code" != 200 ] || answered="ready@$((SECONDS - t0))s"
    sleep 0.5
  done
  said=$(tail -n +"$log_from" "$run/d.log" | grep -F 'wasmkeep cluster markers clean' | head -1 | cut -c1-400)
  if [ -z "$answered" ] && [ -n "$said" ]; then pass "node d (new) refuses the uncleaned $SIDE_APP, naming the cleanup: $said"
  else fail "node d (new) on the uncleaned $SIDE_APP: ${answered:-never ready}, $( [ -n "$said" ] && echo 'cleanup named' || echo 'cleanup not named'): $(tail -n +"$log_from" "$run/d.log" | tail -n 3 | tr '\n' ' ' | cut -c1-400)"; fi
  if [ "$(s3obj nodes/d | sed -n 2p | cut -d' ' -f1)" != live ]; then pass "node d wrote no live lease"
  else fail "node d wrote a live lease on the uncleaned $SIDE_APP"; fi
  if [ -n "$(s3obj "state/$SIDE_APP/leases/t/gone")" ]; then pass "nothing was cleaned at start"
  else fail "the marker of t/gone was removed by the refused start"; fi
  if kill -0 "${pid[d]}" 2>/dev/null; then stop_node d; else wait "${pid[d]}" 2>/dev/null; pid[d]=; fi
  # `cluster markers clean` was removed in 0.15: the cleanup is run by a
  # side whose binary still has it (the old one, 0.14, from a new side of
  # 0.15). A new side without it names the cleanup of 0.14 and refuses the
  # command; with neither side having it, 0.14's end state is written by
  # hand (the marker folded into the floor, deleted, `markers none`).
  has_markers() { "$1" cluster markers --help >/dev/null 2>&1; }
  clean_side=""
  if has_markers "$new_bin"; then clean_side=new; elif has_markers "$old_bin"; then clean_side=old; fi
  if ! has_markers "$new_bin"; then
    if tail -n +"$log_from" "$run/d.log" | grep -F 'wasmkeep cluster markers clean' | grep -qF 'with a `wasmkeep` of 0.14'; then pass "node d (new) names the cleanup of 0.14"
    else fail "node d (new) on the uncleaned $SIDE_APP does not name the cleanup of 0.14: $said"; fi
    run_cli marks-gone new cluster markers clean --bucket "$BUCKET" --app "$SIDE_APP" --yes
    if [ "$RC" = 2 ] && grep -qi 'unrecognized subcommand' "$run/marks-gone.txt"; then pass "the new CLI has no cluster markers (exit 2, unrecognized subcommand)"
    else fail "the new CLI's cluster markers clean: exit $RC (want 2, unrecognized subcommand): $OUT"; fi
  fi
  if [ -n "$clean_side" ]; then
    run_cli marks-clean "$clean_side" cluster markers clean --bucket "$BUCKET" --app "$SIDE_APP" --yes
    [ "$RC" = 0 ] || fail "$clean_side CLI cluster markers clean of $SIDE_APP: exit $RC: $OUT"
  else
    s3 "state/$SIDE_APP/generation-floor" -X PUT --data-binary $'wasmkeep-generation-floor 1\n41\nmarkers none\n' >/dev/null \
      || fail "writing the cleaned generation floor of $SIDE_APP failed"
    del_obj "state/$SIDE_APP/leases/t/gone"
  fi
  start_side "$new_bin"
  if wait_ready d 90; then
    req POST d /actor/t/gone/durable
    g=$(s3obj "state/$SIDE_APP/owners/t/gone" | sed -n 3p)
    if [ "$RS" = 200 ] && [ "${g:-0}" -gt 41 ]; then pass "after the cleanup node d serves $SIDE_APP; t/gone starts at generation $g, above its removed marker's 41"
    else fail "t/gone after the cleanup: $RS, generation '${g:-?}' (want above 41)"; fi
  else fail "node d (new) never ready on $SIDE_APP after the cleanup"; fi
  stop_node d
  sleep 26
  run_cli marks-forget new cluster forget d --bucket "$BUCKET"
  [ "$RC" = 0 ] || { fail "cluster forget d: exit $RC: $OUT"; del_obj nodes/d; }
  SIDE_APP=mv/side
  check_status
fi

phase=end
begin end
# Every alarm armed in the run, read again: still exactly one run each.
late=0
for a in "${!every_alarm[@]}"; do
  req_retry 20 GET a "/actor/t/$a/attempts"
  if [ "$RS" != 200 ] || [ "$RB" != 1 ]; then
    fail "alarm $a (armed on ${every_alarm[$a]}) has run '$RB' times by the end"; late=$((late + 1))
  fi
done
[ "$late" -gt 0 ] || pass "every alarm armed (${#every_alarm[@]}) ran once by the end"
for p in "$clients_pid" "$small_pid"; do kill "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; done
clients_pid=; small_pid=
# What the nodes warned about, by message, per node.
for n in "${NODES[@]}"; do
  sed -nE 's/^[0-9T:.Z-]+ +(WARN|ERROR) +([^ ]+): ([^=]{1,90}).*/\1 \2: \3/p' "$run/$n.log" \
    | sort | uniq -c | sort -rn | head -8 | while read -r line; do note "node $n log: $line"; done
done
step_secs[end]=$((SECONDS - step_t0[end]))
log "---- by step (phase, step, passed, failed, seconds)"
for s in "${steps[@]}"; do
  log "$(printf '%-9s %-28s %4d %4d %5d' "${step_phase[$s]}" "$s" "${step_pass[$s]:-0}" "${step_fail[$s]:-0}" "${step_secs[$s]:-0}")"
done
log "$OLD_VERSION -> $new_label: $fails checks failed; upgrade part ${upgrade_secs}s, whole run $((SECONDS - started_at))s"
log "report: $report; node logs: $run/<node>.log (kept with MIXED_VERSION_KEEP=1)"
[ "$fails" -eq 0 ]
