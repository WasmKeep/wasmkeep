#!/usr/bin/env bash
# bash scripts/verify-sums.sh TAG DIRECTORY [ARCHIVE]
# Authenticate the manifest before trusting any of its filenames or hashes.
set -euo pipefail
cd "$2"
cosign verify-blob --bundle SHA256SUMS.sigstore.json \
  --certificate-identity "https://github.com/WasmKeep/wasmkeep/.github/workflows/release.yml@refs/tags/$1" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com SHA256SUMS
if [ "$#" = 3 ]; then
  awk -v file="$3" 'substr($0, 65) == "  " file { print; n++ } END { exit n != 1 }' SHA256SUMS \
    | sha256sum --strict --quiet -c -
fi
