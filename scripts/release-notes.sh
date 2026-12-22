#!/bin/sh
# Prints the text of one version's section of CHANGELOG.md, or of
# docs/changelog/X.Y.md once a later minor version is out: the lines
# between its `## <version>` heading and the next `## ` heading. Prints
# nothing when there is no such section. Links relative to the repository
# are made absolute, at the version's tag, since a GitHub release text
# resolves nothing relative.
# Usage: scripts/release-notes.sh 0.1.0
set -eu
version=${1:?usage: release-notes.sh <version>}
cd "$(dirname "$0")/.."
base=https://github.com/WasmKeep/wasmkeep/blob/v$version
older=docs/changelog/${version%.*}.md
section() {
  awk -v v="$version" '
    /^## / { if (in_section) exit; in_section = ($2 == v); next }
    in_section
  ' "$1"
}
# The links of an older version's file, relative to docs/changelog, are
# first put back as CHANGELOG.md has them, relative to the repository.
if [ -f "$older" ] && ! grep -Eq "^## $version( |\$)" CHANGELOG.md; then
  section "$older" | sed -E \
    -e 's|\]\(([^):/#.][^):]*)\)|](docs/changelog/\1)|g' \
    -e 's|\]\(\.\./\.\./|](|g' \
    -e 's|\]\(\.\./|](docs/|g'
else
  section CHANGELOG.md
fi \
  | sed -E "s|\]\(([^):/#][^):]*)\)|](${base}/\1)|g" \
  | sed -e '/./,$!d' | sed -e ':a' -e '/^\n*$/{$d;N;ba' -e '}'
