#!/usr/bin/env bash
# Makes one image index from the platform images a release pushed by digest,
# tags it, signs it and verifies the signature (.github/workflows/release.yml,
# jobs "image" and "toolchain").
#
#   scripts/image-index.sh <image> <tag> <digests dir> <signing identity>
#
# <digests dir> holds one empty file per platform image, named by its
# digest without "sha256:". A version's tag is written once: a second run
# must not point X.Y.Z at another image. A run that tagged the index and
# then stopped before its signature (cosign failed, or the job was
# cancelled) is resumed when the existing index holds exactly these
# digests: "Re-run failed jobs" reuses the digests of the first attempt.
# An index of other digests is refused. `dev` moves, and is written again.
#
#   scripts/image-index.sh --same <index.json> <digests dir>
#
# exits 0 when the index (`docker buildx imagetools inspect --raw`) holds
# exactly the digests of the directory: the comparison alone, for its tests.
set -euo pipefail

# The directory's digests, one per line, as an index names them.
built() {
  local f
  for f in "$1"/*; do [ -f "$f" ] && echo "sha256:${f##*/}"; done
  return 0
}

# The index's platform digests and the directory's, sorted, compared.
same() {
  local have want
  have=$(jq -er '.manifests[].digest' "$1" | sort) || return 1
  want=$(built "$2" | sort)
  [ -n "$want" ] && [ "$have" = "$want" ]
}

if [ "${1:-}" = --same ]; then
  [ $# = 3 ] || { echo "usage: $0 --same <index.json> <digests dir>" >&2; exit 2; }
  same "$2" "$3"
  exit
fi

[ $# = 4 ] || { echo "usage: $0 <image> <tag> <digests dir> <signing identity>" >&2; exit 2; }
image=$1 tag=$2 digests=$3 identity=$4
[ "$(built "$digests" | wc -l)" = 2 ] || {
  echo "::error::expected two platform digests"; ls "$digests"; exit 1; }

existing=$(mktemp)
trap 'rm -f "$existing" "$existing.err"' EXIT
if [ "$tag" != dev ] && docker buildx imagetools inspect "$image:$tag" --raw > "$existing" 2>"$existing.err"; then
  if ! same "$existing" "$digests"; then
    echo "::error::$image:$tag exists already, with other images: a published version's image is not replaced (delete the tag by hand if it never was released)"
    echo "the tag holds:"; jq -r '.manifests[]?.digest' "$existing"
    echo "this run built:"; built "$digests"
    exit 1
  fi
  echo "::notice::$image:$tag exists already with this run's images: resuming at its signature"
else
  # Only Buildx's missing-manifest response for this exact reference permits creation.
  if [ "$tag" != dev ] && { [ -s "$existing" ] || [ "$(cat "$existing.err")" != "ERROR: $image:$tag: not found" ]; }; then
    cat "$existing.err" >&2
    echo "::error::could not establish that $image:$tag is absent" >&2
    exit 1
  fi
  mapfile -t sources < <(built "$digests" | sed "s|^|$image@|")
  docker buildx imagetools create -t "$image:$tag" "${sources[@]}"
fi
digest=$(docker buildx imagetools inspect "$image:$tag" --format '{{json .Manifest}}' | jq -r .digest)
[[ $digest =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "::error::invalid index digest"; exit 1; }
docker buildx imagetools inspect "$image@$digest" --raw > "$existing"
same "$existing" "$digests" || {
  echo "::error::$image@$digest does not hold this run's images"
  exit 1
}
verify() {
  cosign verify "$image@$digest" --certificate-identity "$identity" \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com > /dev/null
}
# A resumed run whose first attempt got as far as the signature does not
# sign twice.
if verify 2>/dev/null; then
  echo "$image@$digest is signed already by $identity"
else
  # Rekor sometimes refuses an upload with a server error; a later try
  # usually succeeds.
  for try in 1 2 3 4 5 6; do
    if cosign sign --yes "$image@$digest"; then break; fi
    if [ "$try" = 6 ]; then echo "::error::signing $image@$digest failed 6 times"; exit 1; fi
    sleep $((try * ${SIGN_RETRY_SECONDS:-20}))
  done
  verify
fi
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  echo "\`$image:$tag\` = \`$image@$digest\` (signed)" >> "$GITHUB_STEP_SUMMARY"
fi
