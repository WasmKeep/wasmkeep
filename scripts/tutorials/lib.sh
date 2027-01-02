# Helpers for the tutorial tests, sourced by scripts/test-tutorials.sh before
# each scripts/tutorials/<name>.sh. A test runs the commands of
# the page as written: each fenced block that follows a
# `<!-- test: ID -->` comment is run by `run ID`, in this one shell, as a
# reader would paste it into one terminal. A file that the page shows is a
# block in the file's own language, under a line that is its name alone,
# **`src/counter.ts`**: `write ID` writes it there. The test file adds only
# the checks of what the page says you should see.
#
# A test exits 77 to say it was skipped (a tool it needs is missing).

TUTORIAL=${TUTORIAL:?set TUTORIAL to the page}
OUT=
_out_file=$(mktemp)
_err_file=$(mktemp)
# curl prints a progress meter when its output is not a terminal, as here:
# turn it off, so a test sees what a reader sees.
CURL_HOME=$(mktemp -d)
export CURL_HOME
echo no-progress-meter >"$CURL_HOME/.curlrc"
_on_fail=()

# The text of block ID, without its fences.
block() {
  local text
  text=$(awk -v id="$1" '
    $0 == "<!-- test: " id " -->" { want = 1; next }
    want && /^```/ { if (inside) exit; inside = 1; next }
    inside { print }
  ' "$TUTORIAL")
  [ -n "$text" ] || fail "no block <!-- test: $1 --> in $TUTORIAL"
  printf '%s\n' "$text"
}

# Run block ID in this shell; what it prints on stdout is in $OUT (stderr,
# such as what `time` prints, is shown only).
# A command that fails does not stop the test: the checks that follow say
# what was expected.
run() {
  local code
  code=$(block "$1") || exit 1
  printf '\n-- %s\n' "$1"
  printf '%s\n' "$code" | sed 's/^/$ /'
  set +e
  eval "$code" >"$_out_file" 2>"$_err_file"
  RUN_STATUS=$?
  set -e
  OUT=$(tr -d '\r' <"$_out_file")
  [ -z "$OUT" ] || printf '%s\n' "$OUT" | sed 's/^/  > /'
  sed 's/^/  2> /' "$_err_file"
}

# The name over block ID: what the reader sees is what the test writes.
block_file() {
  local name
  name=$(awk -v id="$1" '
    $0 == "<!-- test: " id " -->" { print name; exit }
    /^\*\*`[^`]+`\*\*$/ { name = substr($0, 4, length($0) - 6); next }
    NF { name = "" }
  ' "$TUTORIAL")
  [ -n "$name" ] || fail "no file name over <!-- test: $1 --> in $TUTORIAL"
  printf '%s\n' "$name"
}

# Write block ID to the file that the page names, as a reader does in an editor.
write() {
  local name text
  name=$(block_file "$1") || exit 1
  text=$(block "$1") || exit 1
  printf '\n-- %s: writes %s\n' "$1" "$name"
  mkdir -p "$(dirname "$name")"
  printf '%s\n' "$text" > "$name"
}

# Run block ID until `expect`-style check CHECK (a function name) passes,
# at most SECS seconds, once a second.
run_until() {
  local secs=$1 id=$2 check=$3 start=$SECONDS
  while :; do
    run "$id"
    if "$check" 2>/dev/null; then return 0; fi
    [ $((SECONDS - start)) -lt "$secs" ] || fail "block $id: $check still false after ${secs}s"
    sleep 1
  done
}

# The checks read $OUT from a here-string, not a pipe: grep -q stops at the
# first match, and under pipefail a writer still writing a long output into
# the closed pipe (printf: Broken pipe) would fail a check that matched.
expect() {
  grep -Eq -- "$1" <<<"$OUT" || fail "expected a line matching '$1'"
  echo "  ok: $1"
}

expect_not() {
  if grep -Eq -- "$1" <<<"$OUT"; then fail "expected no line matching '$1'"; fi
  echo "  ok: no $1"
}

expect_status() {
  [ "$RUN_STATUS" -eq "$1" ] || fail "expected exit status $1, got $RUN_STATUS"
  echo "  ok: exit status $1"
}

# A function to run before exiting on a failure (to show logs).
on_fail() { _on_fail+=("$1"); }

fail() {
  echo "FAIL ($TUTORIAL): $*" >&2
  local f
  for f in "${_on_fail[@]}"; do "$f" >&2 || true; done
  exit 1
}

skip() {
  echo "skipped ($TUTORIAL): $*"
  exit 77
}

need() {
  local tool
  for tool in "$@"; do
    command -v "$tool" >/dev/null 2>&1 || skip "$tool is not installed"
  done
}

# The `wasmkeep` a page asks the reader to have installed: this checkout's,
# first on PATH.
build_wasmkeep() {
  cargo build --release --locked -p wasmkeep-cli
  export PATH="$PWD/target/release:$PATH"
  [ "$(command -v wasmkeep)" = "$PWD/target/release/wasmkeep" ] || fail "wasmkeep is not the one just built"
}

# Fail unless nothing listens on these TCP ports on 127.0.0.1.
ports_free() {
  local port
  for port in "$@"; do
    if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
      fail "port $port is in use; stop what listens on it first"
    fi
  done
}
