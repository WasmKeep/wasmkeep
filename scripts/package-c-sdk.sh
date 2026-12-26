#!/usr/bin/env bash
# Packages the C SDK, and the Zig SDK over it, as release archives:
#
#   scripts/package-c-sdk.sh OUT LABEL [REF]
#
# writes OUT/wasmkeep-c-sdk-LABEL.tar.gz and OUT/wasmkeep-zig-sdk-LABEL.tar.gz
# (LABEL: the version, or the release workflow's dev label; REF: the commit
# or tag the READMEs link to, by default HEAD's commit). Each holds the SDK's
# sources, the bindings `wit-bindgen c` generates for the `actor` world and
# for a front's (so a user needs no wit-bindgen), that WIT, a README (sdks/c/archive,
# sdks/zig/archive) whose links are absolute, LICENSE and the SDK's NOTICE;
# the Zig archive also holds scripts/componentize-core.sh (the C archive
# links a component directly with wasi-sdk's wasm32-wasip2 target and needs
# no adapter). Needs wit-bindgen 0.64.0.
#
# Then, unless CHECK=0, it checks each archive as a user gets it: extracted
# into an empty directory outside the repository, with only the counter
# example's source beside it, it runs the README's build block as written,
# with a wit-bindgen on PATH that fails, and checks that the component is
# valid and exports the actor world's hooks; then the block for a front, with the
# todo app's. That needs wasi-sdk 25 or later
# ($WASI_SDK; scripts/install-wasi-sdk.sh), clang with wasi-libc for the Zig
# archive's C part, Zig 0.17 ($ZIG), wasm-tools, curl and tar.
set -euo pipefail
[ $# -ge 2 ] || { echo 'usage: scripts/package-c-sdk.sh OUT LABEL [REF]' >&2; exit 2; }
mkdir -p "$1"
out=$(cd "$1" && pwd)
label=$2
cd "$(dirname "$0")/.."
ref=${3:-$(git rev-parse HEAD)}
wit=crates/wasmkeep-wit/wit
wit_version=$(sed -n 's/^package wasmkeep:actor@\(.*\);$/\1/p' "$wit/actor.wit")
# The version the sources carry, which a dev label does not change.
sdk_version=$(sed -n 's/^#define WASMKEEP_SDK_VERSION "\(.*\)"$/\1/p' sdks/c/wasmkeep.h)
[ -n "$sdk_version" ] || { echo 'no WASMKEEP_SDK_VERSION in sdks/c/wasmkeep.h' >&2; exit 1; }
[ -n "$wit_version" ] || { echo "$wit/actor.wit: no package wasmkeep:actor@<version>" >&2; exit 1; }
bindgen=$(wit-bindgen --version 2>/dev/null || true)
case $bindgen in
  "wit-bindgen-cli 0.64.0"*) ;;
  *) echo "needs wit-bindgen-cli 0.64.0 (cargo install wit-bindgen-cli --version 0.64.0); found: ${bindgen:-none}" >&2; exit 1 ;;
esac
epoch=$(git log -1 --format=%ct)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# README: the template with its placeholders filled; a tarball resolves no
# relative link, and no placeholder stays.
readme() {
  sed -e "s/@VERSION@/$label/g" -e "s/@SDK_VERSION@/$sdk_version/g" -e "s/@REF@/$ref/g" \
    -e "s/@WIT_VERSION@/$wit_version/g" "$1" > "$2"
  if grep -nP '@[A-Z_]+@|\]\((?!https://)' "$2"; then
    echo "$1: a placeholder left, or a link that is not absolute" >&2; exit 1
  fi
}
# The C SDK's sources into directory $1, and its bindings into $1/gen, a front's into
# $1/gen-front.
c_files() {
  mkdir -p "$1/gen" "$1/gen-front"
  # Every source of the SDK: a new file is in the archive without a list
  # to keep (its tests and the archive's README are in subdirectories).
  install -m 0644 sdks/c/*.h sdks/c/*.c "$1/"
  wit-bindgen c "$wit" --world actor --out-dir "$1/gen" >/dev/null
  wit-bindgen c "$wit" --world front --rename-world actor --out-dir "$1/gen-front" >/dev/null
  chmod 0644 "$1"/gen/* "$1"/gen-front/*
}
common() { # directory; "adapter" also installs the componentize script
  cp -r "$wit" "$1/wit"
  chmod -R u=rwX,go=rX "$1/wit"
  if [ "${2:-}" = adapter ]; then
    mkdir -p "$1/scripts"
    install -m 0755 scripts/componentize-core.sh "$1/scripts/"
  fi
  install -m 0644 LICENSE "$1/"
}
pack() {
  tar --sort=name --mtime="@$epoch" --owner=0 --group=0 --numeric-owner --mode=go-w \
    -C "$work" -cf - "$1" | gzip -n -9 > "$out/$1.tar.gz"
  echo "wrote $out/$1.tar.gz"
}

c=wasmkeep-c-sdk-$label
mkdir "$work/$c"
c_files "$work/$c"
common "$work/$c"
install -m 0644 sdks/c/NOTICE "$work/$c/"
readme sdks/c/archive/README.md "$work/$c/README.md"
pack "$c"

zig=wasmkeep-zig-sdk-$label
mkdir -p "$work/$zig/zig"
install -m 0644 sdks/zig/*.zig "$work/$zig/zig/"
c_files "$work/$zig/c"
common "$work/$zig" adapter
install -m 0644 sdks/zig/NOTICE "$work/$zig/"
readme sdks/zig/archive/README.md "$work/$zig/README.md"
pack "$zig"

[ "${CHECK:-1}" = 0 ] && exit 0

# The README's build of an actor, its first ```bash block, or of a front, the second:
# run as written from the directory that holds the extracted archive and the app.
try() { # archive, example source, app file name, block, component, what it exports
  local dir="$work/try-$1-$4" block
  mkdir -p "$dir/no-wit-bindgen"
  printf '#!/bin/sh\necho "wit-bindgen called: the archive should not need it" >&2\nexit 1\n' \
    > "$dir/no-wit-bindgen/wit-bindgen"
  chmod +x "$dir/no-wit-bindgen/wit-bindgen"
  tar -xzf "$out/$1.tar.gz" -C "$dir"
  cp "$2" "$dir/$3"
  block=$(awk -v n="$4" '/^```bash$/ { on = ++i == n; next } on && /^```$/ { exit } on' "$dir/$1/README.md")
  [ -n "$block" ] || { echo "$1/README.md: no bash block $4" >&2; exit 1; }
  (cd "$dir" && PATH="$dir/no-wit-bindgen:$PATH" bash -euo pipefail -c "$block")
  wasm-tools validate "$dir/$5"
  # The adapter imports WASI interfaces beyond the world (the host links
  # them inert), so check the exports rather than `component targets`.
  wasm-tools component wit "$dir/$5" > "$dir/built.wit"
  grep -q "$6" "$dir/built.wit" && grep -q 'export wasi:http/incoming-handler@' "$dir/built.wit" \
    || { echo "$1: $5 is not of its world" >&2; exit 1; }
  if [ "$4" = 2 ] && grep -qE 'wasmkeep:actor/(storage|alarms|websockets)@' "$dir/built.wit"; then
    echo "$1: $5 imports what a front has not" >&2; exit 1
  fi
  python3 -I scripts/check-call-stack.py "$dir/$5"
  echo "built $(wc -c < "$dir/$5") bytes from $1.tar.gz"
}
try "$c" examples/c-counter/counter.c app.c 1 actor.wasm 'export on-init: func'
try "$c" examples/c-todo-front/front.c front.c 2 front.wasm 'import wasmkeep:actor/actors@'
try "$zig" examples/zig-counter/counter.zig app.zig 1 actor.wasm 'export on-init: func'
try "$zig" examples/zig-todo-front/front.zig front.zig 2 front.wasm 'import wasmkeep:actor/actors@'
