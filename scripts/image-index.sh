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

# The index's platform digests and the directory's, sorted, one per line.
same() {
  local have want
  have=$(jq -r '.manifests[]?.digest' "$1" | sort)
  want=$(find "$2" -maxdepth 1 -type f -printf 'sha256:%f\n' | sort)
  [ -n "$want" ] && [ "$have" = "$want" ]
}

if [ "${1:-}" = --same ]; then
  [ $# = 3 ] || { echo "usage: $0 --same <index.json> <digests dir>" >&2; exit 2; }
  same "$2" "$3"
  exit
fi

[ $# = 4 ] || { echo "usage: $0 <image> <tag> <digests dir> <signing identity>" >&2; exit 2; }
image=$1 tag=$2 digests=$3 identity=$4
[ "$(find "$digests" -maxdepth 1 -type f | wc -l)" = 2 ] || {
  echo "::error::expected two platform digests"; ls "$digests"; exit 1; }

existing=$(mktemp)
trap 'rm -f "$existing"' EXIT
if [ "$tag" != dev ] && docker buildx imagetools inspect "$image:$tag" --raw > "$existing" 2>/dev/null; then
  if ! same "$existing" "$digests"; then
    echo "::error::$image:$tag exists already, with other images: a published version's image is not replaced (delete the tag by hand if it never was released)"
    echo "the tag holds:"; jq -r '.manifests[]?.digest' "$existing"
    echo "this run built:"; find "$digests" -maxdepth 1 -type f -printf 'sha256:%f\n'
    exit 1
  fi
  echo "::notice::$image:$tag exists already with this run's images: resuming at its signature"
else
  # shellcheck disable=SC2046 # one argument per digest
  docker buildx imagetools create -t "$image:$tag" $(find "$digests" -maxdepth 1 -type f -printf "$image@sha256:%f ")
fi
digest=$(docker buildx imagetools inspect "$image:$tag" --format '{{json .Manifest}}' | jq -r .digest)
docker buildx imagetools inspect "$image@$digest"
verify() {
  cosign verify "$image@$digest" --certificate-identity "$identity" \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com > /dev/null
}
# A resumed run whose first attempt got as far as the signature does not
# sign twice.
if verify 2>/dev/null; then
  echo "$image@$digest is signed already by $identity"
else
  cosign sign --yes "$image@$digest"
  verify
fi
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  echo "\`$image:$tag\` = \`$image@$digest\` (signed)" >> "$GITHUB_STEP_SUMMARY"
fi
