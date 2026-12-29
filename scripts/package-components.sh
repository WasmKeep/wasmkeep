#!/usr/bin/env bash
# One archive of the components that a release carries, wasmkeep-components-<LABEL>.tar.gz: every
# .wasm of DIST with THIRD_PARTY_NOTICES-components.txt, the licenses and a README that says what
# each file is (deploy/components/README.md). release.yml calls it once DIST has them all.
#
#   scripts/package-components.sh DIST LABEL REF OUT
#
# REF: the tag or commit that the README's links lead to. The same input gives the same bytes.
set -euo pipefail
[ $# = 4 ] || { echo 'usage: scripts/package-components.sh DIST LABEL REF OUT' >&2; exit 2; }
root=$(cd "$(dirname "$0")/.." && pwd)
dist=$1 label=$2 ref=$3 out=$4
name=wasmkeep-components-$label
readme=$root/deploy/components/README.md
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$out" "$work/$name"
install -m 0644 "$dist"/*.wasm "$dist/THIRD_PARTY_NOTICES-components.txt" "$root/LICENSE" "$root/NOTICE" "$work/$name/"
# The README names each file that is there, and none that is not.
# shellcheck disable=SC2016 # the README's own backquotes
named=$(grep -oE '`[a-z-]+\.wasm`' "$readme" | tr -d '`' | sort -u)
there=$(cd "$work/$name" && printf '%s\n' *.wasm | sort -u)
[ "$named" = "$there" ] || {
  echo "deploy/components/README.md names other components than are there (< named, > there):" >&2
  diff <(echo "$named") <(echo "$there") >&2 || true
  exit 1
}
sed -e "s/@VERSION@/$label/g" -e "s/@REF@/${ref//\//\\/}/g" "$readme" >"$work/$name/README.md"
# An archive resolves no relative link, and no placeholder stays.
if grep -nP '@[A-Z]+@|\]\((?!https://)' "$work/$name/README.md"; then
  echo "deploy/components/README.md: a placeholder left, or a link that is not absolute" >&2
  exit 1
fi
chmod 0644 "$work/$name/README.md"
epoch=$(git -C "$root" log -1 --format=%ct)
tar --sort=name --mtime="@$epoch" --owner=0 --group=0 --numeric-owner --mode=go-w \
  -C "$work" -cf - "$name" | gzip -n -9 >"$out/$name.tar.gz"
