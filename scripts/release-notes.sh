#!/bin/sh
# Prints a version's full notes, its GitHub release text: two lines for who
# comes to WasmKeep by that page, then what its minor version's page,
# docs/changelog/X.Y.md, has under "## X.Y.Z (date)" after the line
# "**Full notes**" (scripts/release_bump.py, version_section). Not the points
# above that line, and nothing of another version. Prints nothing for a version
# that is not there or has no notes. Links relative to the repository are made
# absolute, at the version's tag: a GitHub release text resolves nothing
# relative.
# Usage: scripts/release-notes.sh 0.1.0
set -eu
version=${1:?usage: release-notes.sh <version>}
cd "$(dirname "$0")/.."
base=https://github.com/WasmKeep/wasmkeep/blob/v$version
minor=${version%.*}
page=docs/changelog/$minor.md
[ -f "$page" ] || exit 0
notes=$(awk -v heading="## $version (" '
  /^## / { ours = index($0, heading) == 1; notes = 0; next }
  !ours { next }
  !notes { notes = $0 == "**Full notes**"; blank = ""; any = 0; next }
  /^$/ { blank = blank "\n"; next }
  { printf "%s%s\n", any ? blank : "", $0; blank = ""; any = 1 }
' "$page" \
  | sed -E \
    -e "s|\]\((#[^)]*)\)|]($minor.md\1)|g" \
    -e 's|\]\(([^):/#.][^):]*)\)|](docs/changelog/\1)|g' \
    -e 's|\]\(\.\./\.\./|](|g' \
    -e 's|\]\(\.\./|](docs/|g' \
    -e "s|\]\(([^):/#][^):]*)\)|](${base}/\1)|g")
# A page without text is found by what calls this: no lines above nothing.
[ -n "$notes" ] || exit 0
cat <<EOF
WasmKeep runs stateful actors on your own servers: small programs, each with a name and a SQLite database of its own.
**[Install or try it](${base}/docs/start/install.md)** · [upgrade a cluster](${base}/docs/operate/upgrading.md) · [documentation](https://docs.wasmkeep.dev)

EOF
printf '%s\n' "$notes"
