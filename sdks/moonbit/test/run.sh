#!/usr/bin/env bash
# The MoonBit SDK's request-body reader against a fake host
# (sdks/test/fake-http.mjs): a test actor (app/) built with ../build.sh, and
# the core module's request handler run under Node with the WASI HTTP
# imports faked: a body that ends with failed trailers must not read as a
# complete one. Needs what ../build.sh needs (moon, wit-bindgen, wasm-tools)
# and Node.
set -euo pipefail
cd "$(dirname "$0")"
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
cp -r app "$out/app"
../build.sh "$out/app" "$out/body_test.wasm"
node ../../test/fake-http.mjs "$out/app/gen/_build/wasm/release/build/gen/gen.wasm"
