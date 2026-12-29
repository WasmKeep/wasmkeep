#!/bin/sh
# Prints a version's full notes, its GitHub release text: two lines for who
# comes to WasmKeep by that page, then docs/changelog/
# X.Y.Z.md without its title and links, up to a line `---`, then its parts
# (X.Y.Z-2.md, ...) if the notes were cut in several pages
# (scripts/release_bump.py, note_pages). Prints nothing for a version that
# has no page, or a page without text. Links relative to the repository are
# made absolute, at the
# version's tag, since a GitHub release text resolves nothing relative.
# Usage: scripts/release-notes.sh 0.1.0
set -eu
version=${1:?usage: release-notes.sh <version>}
cd "$(dirname "$0")/.."
base=https://github.com/WasmKeep/wasmkeep/blob/v$version
set -- "docs/changelog/$version.md"
[ -f "$1" ] || exit 0
while next=docs/changelog/$version-$(($# + 1)).md && [ -f "$next" ]; do set -- "$@" "$next"; done
# "The list continues" stands where no blank line was.
notes=$(awk '
  FNR == 1 { top = 1 }
  top { if ($0 == "---") { top = 0; start = FNR + 1 } else next }
  FNR <= start { next }
  /^Continued in \[part [0-9]+\]\(/ { next }
  /^The list continues in \[part [0-9]+\]\(/ { blank = ""; next }
  /^$/ { blank = blank "\n"; next }
  { printf "%s%s\n", blank, $0; blank = "" }
' "$@" \
  | sed -E \
    -e 's|\]\(([^):/#.][^):]*)\)|](docs/changelog/\1)|g' \
    -e 's|\]\(\.\./\.\./|](|g' \
    -e 's|\]\(\.\./|](docs/|g' \
    -e "s|\]\(([^):/#][^):]*)\)|](${base}/\1)|g")
# A page without text is found by what calls this: no lines above nothing.
[ -n "$notes" ] || exit 0
cat <<EOF
WasmKeep runs stateful actors on your own servers: small programs, each with a name and a SQLite database of its own.
**[Install or try it](${base}/README.md#start-here)** · [upgrade a cluster](${base}/docs/cluster-upgrades.md) · [documentation](https://docs.wasmkeep.dev)

EOF
printf '%s\n' "$notes"
