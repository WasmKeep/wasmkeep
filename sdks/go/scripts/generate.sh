#!/usr/bin/env bash
# Regenerates what the module ships from crates/wasmkeep-wit/wit:
#   internal/gen     the bindings the wasmkeep package wraps on TinyGo (and
#                    on the host, for `go test`): `wit-bindgen go`'s, as
#                    componentize-go writes them, on the patched runtime
#                    support in internal/wit (see internal/wit/README.md)
#   internal/stdgen  the same bindings it wraps on standard Go, on the
#                    upstream go.bytecodealliance.org/pkg
#                    (imports/ and exports/wit_exports in both; the two
#                    other packages in exports/ are written by hand and kept)
#   wit              the WIT both encode the component against: the actor
#                    world plus, for TinyGo, the wasi:filesystem imports its
#                    runtime makes whether or not a program uses them (the
#                    host provides them inert: no directories)
# All are committed, so an app needs only its compiler (and componentize-go
# for standard Go) to build; CI runs this and fails on a difference.
#   go install github.com/bytecodealliance/componentize-go@v0.5.4
set -euo pipefail
cd "$(dirname "$0")/.."
WIT=../../crates/wasmkeep-wit/wit
COMPONENTIZE_GO=${COMPONENTIZE_GO:-componentize-go}
liftfree=$(mktemp -d)/liftfree
trap 'rm -rf "$(dirname "$liftfree")"' EXIT
go build -o "$liftfree" scripts/liftfree.go
rm -rf wit
cp -r "$WIT" wit
cat > wit/tinygo.wit <<'WIT'
package wasmkeep:actor@0.2.0;

/// The actor world plus what TinyGo's runtime imports.
world actor-tinygo {
    include actor;
    import wasi:filesystem/types@0.2.12;
    import wasi:filesystem/preopens@0.2.12;
}
WIT

# bindings TREE TAG [EXPORTS_TAG]: the actor world's bindings into
# internal/TREE, every file behind the build constraint TAG (the exports
# behind EXPORTS_TAG).
bindings() {
  local tree=internal/$1 tag=$2 exports_tag=${3:-$2}
  rm -rf "$tree/imports" "$tree/exports/wit_exports"
  "$COMPONENTIZE_GO" -d wit -w wasmkeep:actor/actor@0.2.0 --ignore-toml-files --quiet \
    bindings --pkg-name "github.com/wasmkeep/wasmkeep/sdks/go/$tree" --format -o "$tree"
  find "$tree/imports" "$tree/exports/wit_exports" -type f \( -name '*.go' -o -name '*.s' \) |
    while read -r f; do
      local t=$tag
      case $f in "$tree"/exports/wit_exports/*) t=$exports_tag ;; esac
      { printf '//go:build %s\n\n' "$t"; cat "$f"; } > "$f.tmp"
      mv "$f.tmp" "$f"
    done
}

# Standard Go for wasip1 only: TinyGo and the host (`go vet`, `go test`)
# never see them.
bindings stdgen 'wasip1 && !tinygo'
# Upstream's cabi_realloc pins what the host writes until an export with
# parameters unpins it: unpin after each lift instead (internal/stdpin).
find internal/stdgen/imports internal/stdgen/exports/wit_exports -type f -name '*.go' -print0 |
  sort -z | xargs -0 "$liftfree" -std
gofmt -w internal/stdgen

# TinyGo, and the host for `go test` (the exports only for TinyGo), on the
# patched copy of the runtime and types packages: upstream's do not build
# with TinyGo.
bindings gen '!wasip1 || tinygo' 'tinygo.wasm'
find internal/gen/imports internal/gen/exports/wit_exports -type f -name '*.go' -exec sed -i \
  -e 's#"go.bytecodealliance.org/pkg/wit/runtime"#"github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/runtime"#' \
  -e 's#"go.bytecodealliance.org/pkg/wit/types"#"github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/types"#' {} +
# TinyGo's cabi_realloc keeps what the host writes into the guest until it is
# freed: lift into Go memory and free (scripts/liftfree.go).
find internal/gen/imports internal/gen/exports/wit_exports -type f -name '*.go' -print0 |
  sort -z | xargs -0 "$liftfree"
gofmt -w internal/gen
if grep -rq '"go\.bytecodealliance\.org/' internal/gen internal/wit; then
  echo "internal/gen or internal/wit still imports go.bytecodealliance.org" >&2
  exit 1
fi
if grep -rqE '\bunsafe\.(String|Slice)\(' internal/gen; then
  echo "internal/gen still lifts into memory it never frees (unsafe.String or unsafe.Slice)" >&2
  exit 1
fi
loops=$(grep -rcE '^\s*for index := 0; index < int\(' internal/gen | awk -F: '{s+=$2} END {print s+0}')
frees=$(grep -rcE '^\s*witRuntime\.FreeList\(' internal/gen | awk -F: '{s+=$2} END {print s+0}')
if [ "$loops" != "$frees" ]; then
  echo "internal/gen has $loops list-lifting loops but $frees frees" >&2
  exit 1
fi
