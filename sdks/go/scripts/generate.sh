#!/usr/bin/env bash
# Regenerates what the module ships from crates/wasmkeep-wit/wit:
#   internal/gen     the wit-bindgen-go bindings the wasmkeep package wraps
#                    on TinyGo
#   internal/stdgen  the componentize-go bindings it wraps on standard Go
#                    (imports/ and exports/wit_exports; the two other
#                    packages in exports/ are written by hand and kept)
#   wit              the WIT both encode the component against: the actor
#                    world plus, for TinyGo, the wasi:filesystem imports its
#                    runtime makes whether or not a program uses them (the
#                    host provides them inert: no directories)
# All are committed, so an app needs only its compiler (and componentize-go
# for standard Go) to build; CI runs this and fails on a difference.
#   go install go.bytecodealliance.org/cmd/wit-bindgen-go@v0.7.0
#   go install github.com/bytecodealliance/componentize-go@v0.5.4
set -euo pipefail
cd "$(dirname "$0")/.."
WIT=../../crates/wasmkeep-wit/wit
WIT_BINDGEN_GO=${WIT_BINDGEN_GO:-wit-bindgen-go}
COMPONENTIZE_GO=${COMPONENTIZE_GO:-componentize-go}
rm -rf internal/gen wit
mkdir -p internal/gen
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
"$WIT_BINDGEN_GO" generate --world actor --out internal/gen "$WIT" >/dev/null

rm -rf internal/stdgen/imports internal/stdgen/exports/wit_exports
"$COMPONENTIZE_GO" -d wit -w wasmkeep:actor/actor@0.2.0 --ignore-toml-files --quiet \
  bindings --pkg-name github.com/wasmkeep/wasmkeep/sdks/go/internal/stdgen --format -o internal/stdgen
# Built only by standard Go for wasip1: TinyGo and the host (`go vet`,
# `go test`) never see them.
find internal/stdgen/imports internal/stdgen/exports/wit_exports -type f \( -name '*.go' -o -name '*.s' \) |
  while read -r f; do
    { printf '//go:build wasip1 && !tinygo\n\n'; cat "$f"; } > "$f.tmp"
    mv "$f.tmp" "$f"
  done
