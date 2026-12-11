#!/usr/bin/env bash
# The release, in three steps (docs/releasing.md):
#
#   scripts/release.sh prepare X.Y.Z [--base BRANCH]
#       Bumps every version on a new branch from origin/BRANCH (main by
#       default, release/X.Y for a patch of an older line), checks the
#       lockfiles changed only in WasmKeep's own versions, commits
#       "release: X.Y.Z" and opens the pull request of that title.
#   scripts/release.sh tag X.Y.Z [--base BRANCH] [--at SHA]
#       Once that pull request is merged: waits for the job "full suite" of
#       CI to pass on its merge commit, creates and pushes the two signed
#       tags, waits for release.yml, checks the draft's files against
#       SHA256SUMS, publishes the draft as a pre-release, and prints the
#       publish.yml run, whose registries a maintainer approves.
#       --at SHA tags a later commit of BRANCH instead, when a fix had to
#       land after the release commit: one that descends from it, whose
#       versions still say X.Y.Z, and whose full suite passed.
#   scripts/release.sh verify X.Y.Z
#       Checks every registry from outside, and the x86_64 tarball.
#
# Each step looks at what is already done first, so running it again after
# a stop goes on from there. It stops at the first thing that is not as
# expected, with the error. It never builds, publishes to a registry,
# merges, approves a deployment, cancels a run, or moves, deletes or pushes
# again an existing tag; the commit and the tags are signed by git's own
# configuration, which this script never overrides.
#
# Needs: git, gh (logged in), python3 3.11+, cargo (prepare), jq, curl,
# sha256sum, npm (verify).
set -euo pipefail

cd "$(dirname "$0")/.."
REPO=WasmKeep/wasmkeep
POLL=60   # seconds between two looks at a run: GitHub's rate limit is shared

die() { printf 'release.sh: %s\n' "$*" >&2; exit 1; }
say() { printf '==> %s\n' "$*"; }

usage() {
  sed -n '2,19p' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 2
}

[ $# -ge 2 ] || usage
step=$1 version=$2
shift 2
base=main
at=""
while [ $# -gt 0 ]; do
  case "$1" in
    --base) [ $# -ge 2 ] || usage; base=$2; shift 2 ;;
    --at) [ $# -ge 2 ] || usage; at=$2; shift 2 ;;
    *) usage ;;
  esac
done
case "$step" in prepare|tag|verify) ;; *) usage ;; esac
if [ -n "$at" ]; then
  [ "$step" = tag ] || usage
  [[ $at =~ ^[0-9a-f]{7,40}$ ]] || die "--at $at: give the commit's id (hex), not a branch or tag name"
fi
python3 -I scripts/release_bump.py parse "$version" >/dev/null || die "'$version' is not a version X.Y.Z"
line=${version%.*}
case "$base" in
  main|"release/$line"|"release/$line".*) ;;
  *) die "--base $base: a release is cut from main or from release/$line" ;;
esac
title="release: $version"
tag="v$version"
go_tag="sdks/go/v$version"

clean_tree() {
  [ -z "$(git status --porcelain)" ] || die "the working tree has changes: commit or stash them first"
}

# The merge commit of the merged pull request titled exactly "release:
# X.Y.Z" into $base, on origin/$base. Empty when there is none yet.
merged_release_sha() {
  local sha
  sha=$(gh pr list --repo "$REPO" --state merged --base "$base" --search "\"$title\" in:title" \
      --json title,mergeCommit \
    | jq -r --arg t "$title" '[.[] | select(.title == $t)]
        | if length > 1 then error("several merged pull requests titled \($t)") else .[0].mergeCommit.oid // "" end') \
    || die "cannot ask GitHub for the merged pull request \"$title\""
  [ -n "$sha" ] || return 0
  git merge-base --is-ancestor "$sha" "origin/$base" \
    || die "the merge commit $sha of \"$title\" is not on origin/$base"
  printf '%s\n' "$sha"
}

# The rule of release.yml and publish.yml: among the CI runs for the commit
# on $base, of any event, one whose job "full suite" concluded success.
# Waits while a run without it is queued or in progress; fails once none is.
wait_full_suite() {
  local sha=$1 runs id event status full waiting empty=0
  say "waiting for the full suite of CI on $sha ($base)"
  while :; do
    runs=$(gh run list --repo "$REPO" --workflow ci.yml --commit "$sha" --limit 100 \
      --json databaseId,event,status,headBranch \
      | jq -c --arg b "$base" '[.[] | select(.headBranch == $b)]') \
      || die "cannot list the CI runs for $sha"
    if [ "$(jq length <<<"$runs")" -eq 0 ]; then
      # A push run is listed a few seconds after the merge: three looks.
      empty=$((empty + 1))
      [ "$empty" -lt 3 ] || die "no CI run on $base for $sha: push runs start on main and release/**"
      sleep "$POLL"
      continue
    fi
    waiting=0
    while read -r id event status; do
      full=$(gh api "repos/$REPO/actions/runs/$id/jobs?per_page=100" --paginate \
        --jq '.jobs[] | select(.name == "full suite") | .conclusion') \
        || die "cannot read the jobs of run $id"
      printf '    run %s (%s): %s, full suite: %s\n' "$id" "$event" "$status" "${full:-not run}"
      if [ "$full" = success ]; then
        say "the full suite passed on $sha (run $id)"
        return 0
      fi
      [ "$status" = completed ] || waiting=$((waiting + 1))
    done < <(jq -r '.[] | "\(.databaseId) \(.event) \(.status)"' <<<"$runs")
    [ "$waiting" -gt 0 ] || die "no CI run for $sha has a full suite that passed, and none is running: see https://github.com/$REPO/actions/workflows/ci.yml, fix forward or re-run the failed jobs, then run this again"
    sleep "$POLL"
  done
}

# ---------------------------------------------------------------- prepare
prepare() {
  clean_tree
  git fetch --quiet origin "$base" || die "cannot fetch origin/$base"
  local sha pr branch="release-prep/$version" old
  sha=$(merged_release_sha)
  [ -z "$sha" ] || { say "\"$title\" is merged already ($sha): next, scripts/release.sh tag $version --base $base"; return 0; }
  pr=$(gh pr list --repo "$REPO" --state open --base "$base" --search "\"$title\" in:title" --json title,url \
    | jq -r --arg t "$title" '[.[] | select(.title == $t)][0].url // ""') \
    || die "cannot ask GitHub for an open pull request \"$title\""
  [ -z "$pr" ] || { say "the release pull request is open: $pr (merge it, then scripts/release.sh tag $version)"; return 0; }

  if git ls-remote --exit-code --heads origin "$branch" >/dev/null 2>&1; then
    say "origin/$branch exists: opening its pull request"
    git fetch --quiet origin "$branch"
    [ "$(git log -1 --format=%s "origin/$branch")" = "$title" ] \
      || die "origin/$branch does not end with the commit \"$title\": look at it, delete the branch if it is stale, and run this again"
  else
    old=$(git show "origin/$base:Cargo.toml" | sed -n 's/^version = "\(.*\)"/\1/p' | head -1)
    [ "$old" != "$version" ] || die "origin/$base already carries $version, and no pull request \"$title\" was merged"
    git show-ref --verify --quiet "refs/heads/$branch" \
      && die "a local branch $branch exists: delete it or push it, then run this again"
    say "bumping $old to $version on $branch, from origin/$base"
    git switch --quiet --no-track -c "$branch" "origin/$base"
    python3 -I scripts/release_bump.py bump "$old" "$version" "$(date -u +%F)"
    local locks=() lock dir
    mapfile -t locks < <(git ls-files '*Cargo.lock')
    for lock in "${locks[@]}"; do
      dir=$(dirname "$lock")
      cargo update --quiet --workspace --manifest-path "$dir/Cargo.toml" \
        || die "cargo update --workspace failed in $dir"
    done
    python3 -I scripts/release_bump.py check-locks "$old" "$version" "${locks[@]}" \
      || die "a lockfile changed beyond the WasmKeep versions (above): nothing committed; to start again: git restore . && git switch - && git branch -D $branch"
    python3 -I scripts/check-versions.py || die "scripts/check-versions.py failed after the bump"
    [ -n "$(scripts/release-notes.sh "$version")" ] || die "CHANGELOG.md has no text for $version"
    git add -A
    git commit --quiet -m "$title" -m "The version, every lockfile's WasmKeep packages, the SDK manifests, the release-pinned links in the docs, and the date of the CHANGELOG section."
    [ "$(git log -1 --format=%G?)" = G ] || die "the commit is not signed with a good signature (git log --format=%G? says $(git log -1 --format=%G?)): check git's signing configuration"
    git push --quiet -u origin "$branch"
  fi
  pr=$(gh pr create --repo "$REPO" --base "$base" --head "$branch" --title "$title" \
    --body "Release $version: the version bump of \`scripts/release.sh prepare\`. Its section in CHANGELOG.md is the release text. Once this is merged, \`scripts/release.sh tag $version\` waits for the full suite on the merge commit.") \
    || die "cannot open the pull request"
  say "opened $pr: merge it once its checks pass, then scripts/release.sh tag $version"
}

# ---------------------------------------------------------------- tag
# Prints the commit an existing tag points at (local, else remote), or
# nothing; fails for a lightweight tag.
tag_target() {
  local name=$1 kind
  if git rev-parse -q --verify "refs/tags/$name" >/dev/null; then
    kind=$(git cat-file -t "refs/tags/$name")
    [ "$kind" = tag ] || die "$name is a lightweight tag: it cannot be used, and is never moved by this script"
    git rev-parse "refs/tags/$name^{commit}"
  fi
}

remote_tag_target() {
  local name=$1 out
  out=$(git ls-remote origin "refs/tags/$name" "refs/tags/$name^{}") || die "cannot list origin's tags"
  # The peeled line (^{}) is the commit of an annotated tag; a lightweight
  # tag has none.
  if [ -n "$out" ]; then
    grep -q '\^{}$' <<<"$out" || die "origin's $name is a lightweight tag: release the next patch version instead"
    awk '/\^\{\}$/ { print $1 }' <<<"$out"
  fi
}

check_tag() {
  local name=$1 sha=$2
  [ "$(git cat-file -t "refs/tags/$name")" = tag ] || die "$name is not an annotated tag"
  [ "$(git rev-parse "refs/tags/$name^{commit}")" = "$sha" ] || die "$name does not point at $sha"
  git tag -v "$name" >/dev/null 2>&1 || die "git tag -v $name: the signature does not verify (run it to see why)"
}

tag() {
  clean_tree
  git fetch --quiet origin "$base" || die "cannot fetch origin/$base"
  local sha
  sha=$(merged_release_sha)
  [ -n "$sha" ] || die "no merged pull request \"$title\" into $base: run scripts/release.sh prepare $version, and merge its pull request"
  git fetch --quiet origin "$sha" 2>/dev/null || true
  [ "$(git show "$sha:Cargo.toml" | sed -n 's/^version = "\(.*\)"/\1/p' | head -1)" = "$version" ] \
    || die "Cargo.toml at $sha is not $version"
  say "the release commit: $sha"
  if [ -n "$at" ]; then
    # A later commit instead (a fix landed after the release commit): on
    # $base, after the release commit, with the same versions. Its full
    # suite is waited for below, as the release commit's would be.
    local target
    git fetch --quiet origin "$at" 2>/dev/null || true
    target=$(git rev-parse -q --verify "$at^{commit}") || die "--at $at: no such commit on origin/$base"
    git merge-base --is-ancestor "$target" "origin/$base" || die "--at $target is not on origin/$base"
    git merge-base --is-ancestor "$sha" "$target" \
      || die "--at $target does not descend from the release commit $sha of \"$title\""
    python3 -I scripts/release_bump.py check-versions-at "$target" "$version" >/dev/null \
      || die "--at $target: its versions are not all $version (above): a commit after the next version bump cannot carry v$version"
    say "tagging $target, a later commit of $base, instead of the release commit"
    sha=$target
  fi

  local name local_sha remote_sha missing=()
  for name in "$tag" "$go_tag"; do
    local_sha=$(tag_target "$name")
    remote_sha=$(remote_tag_target "$name")
    if [ -n "$remote_sha" ]; then
      [ "$remote_sha" = "$sha" ] || die "origin's $name points at $remote_sha, not $sha: a tag is never moved; release the next patch version instead"
      [ -n "$local_sha" ] || git fetch --quiet origin "refs/tags/$name:refs/tags/$name"
      check_tag "$name" "$sha"
      say "$name is on origin already, at $sha"
    else
      [ -z "$local_sha" ] || [ "$local_sha" = "$sha" ] \
        || die "the local $name points at $local_sha, not $sha: look at it (it was never pushed) before anything else"
      missing+=("$name")
    fi
  done

  if [ "${#missing[@]}" -gt 0 ]; then
    wait_full_suite "$sha"
    for name in "${missing[@]}"; do
      if [ -z "$(tag_target "$name")" ]; then
        if [ "$name" = "$tag" ]; then
          git tag -s "$name" -m "WasmKeep $version" "$sha"
        else
          git tag -s "$name" -m "WasmKeep Go SDK $version" "$sha"
        fi
      fi
      check_tag "$name" "$sha"
    done
    local refs=()
    for name in "${missing[@]}"; do refs+=("refs/tags/$name"); done
    say "pushing ${missing[*]}"
    git push --atomic origin "${refs[@]}" || die "git push --atomic of ${missing[*]} failed: nothing was pushed; run this again"
  fi

  # release.yml, started by the tag.
  local run status conclusion looks=0
  say "waiting for release.yml on $tag"
  while :; do
    looks=$((looks + 1))
    read -r run status conclusion < <(gh run list --repo "$REPO" --workflow release.yml --commit "$sha" \
      --limit 20 --json databaseId,headBranch,event,status,conclusion \
      | jq -r --arg t "$tag" '[.[] | select(.headBranch == $t and .event == "push")][0]
          | if . == null then "none - -" else "\(.databaseId) \(.status) \(.conclusion)" end') \
      || die "cannot list the release.yml runs"
    if [ "$run" != none ] && [ "$status" = completed ]; then
      [ "$conclusion" = success ] \
        || die "release.yml concluded $conclusion: https://github.com/$REPO/actions/runs/$run (re-run its failed jobs, then run this again)"
      say "release.yml passed: https://github.com/$REPO/actions/runs/$run"
      break
    fi
    if [ "$run" = none ]; then
      [ "$looks" -le 10 ] || die "no release.yml run for $tag after $((looks * POLL / 60)) minutes: see https://github.com/$REPO/actions/workflows/release.yml"
      echo "    release.yml: not started yet"
    else
      echo "    release.yml: $status, https://github.com/$REPO/actions/runs/$run"
    fi
    sleep "$POLL"
  done

  # The draft's files: SHA256SUMS lists every file but itself, each file
  # has its Sigstore bundle, nothing else is attached, and each file's
  # digest is the one SHA256SUMS gives.
  # A draft is not served by the releases/tags endpoint: read the list.
  local release
  release=$(gh api "repos/$REPO/releases?per_page=100" --paginate \
    | jq -s --arg t "$tag" '[.[][] | select(.tag_name == $t)] | .[0] // empty') \
    || die "cannot read the release $tag"
  [ -n "$release" ] || die "release.yml passed but there is no release $tag"
  dir=$(mktemp -d)
  trap 'rm -rf "$dir"' EXIT
  printf '%s\n' "$release" > "$dir/release.json"
  gh release download "$tag" --repo "$REPO" --pattern SHA256SUMS --dir "$dir" \
    || die "cannot download SHA256SUMS of $tag"
  python3 -I scripts/release_bump.py check-assets "$dir/SHA256SUMS" "$dir/release.json" \
    || die "the files of $tag do not match its SHA256SUMS (above): look at the draft before anything else"

  if [ "$(jq -r .draft <<<"$release")" = true ]; then
    gh release edit "$tag" --repo "$REPO" --draft=false --prerelease >/dev/null \
      || die "gh release edit $tag --draft=false --prerelease failed"
    say "published $tag as a pre-release"
  else
    say "$tag is published already"
  fi

  # publish.yml, started by the release. Its registries wait for a
  # maintainer's approval: printed here, never given here.
  local tries=0
  while :; do
    run=$(gh run list --repo "$REPO" --workflow publish.yml --commit "$sha" --limit 20 \
        --json databaseId,headBranch,event \
      | jq -r --arg t "$tag" '[.[] | select(.headBranch == $t)][0].databaseId // ""') \
      || die "cannot list the publish.yml runs"
    [ -z "$run" ] || break
    tries=$((tries + 1))
    [ "$tries" -le 10 ] || die "no publish.yml run for $tag after $((tries * POLL / 60)) minutes: see https://github.com/$REPO/actions/workflows/publish.yml"
    sleep "$POLL"
  done
  say "publish.yml: https://github.com/$REPO/actions/runs/$run"
  say "next: review that run and approve its registries deployment, then scripts/release.sh verify $version"
}

# ---------------------------------------------------------------- verify
# The checks below are called by name, through check.
# shellcheck disable=SC2329
verify() {
  local ua="wasmkeep-release-verify" failed=0
  check() {   # name, then a command that prints what it found
    local name=$1 found
    shift
    if found=$("$@" 2>&1); then
      printf 'ok    %-12s %s\n' "$name" "$found"
    else
      printf 'FAIL  %-12s %s\n' "$name" "$found" >&2
      failed=1
    fi
  }
  npm_check() {
    local tags
    # Some npm versions wrap the object in an array.
    tags=$(npm view "@wasmkeep/sdk" dist-tags --json | jq -c 'if type == "array" then .[0] else . end') \
      || { echo "npm view failed"; return 1; }
    jq -e --arg v "$version" 'to_entries | map(select(.value == $v)) | length > 0' <<<"$tags" >/dev/null \
      || { echo "no dist-tag points at $version: $(jq -c . <<<"$tags")"; return 1; }
    jq -r --arg v "$version" 'to_entries | map(select(.value == $v) | .key) | "dist-tags " + join(", ")' <<<"$tags"
  }
  pypi_check() {
    local body
    body=$(curl -fsS -A "$ua" "https://pypi.org/pypi/wasmkeep/$version/json") || { echo "PyPI has no wasmkeep $version"; return 1; }
    jq -e '[.urls[].packagetype] | (index("bdist_wheel") != null) and (index("sdist") != null)' <<<"$body" >/dev/null \
      || { echo "wasmkeep $version lacks a wheel or a source archive"; return 1; }
    jq -r '"files " + ([.urls[].filename] | join(", "))' <<<"$body"
  }
  crates_check() {
    local body
    body=$(curl -fsS -A "$ua" "https://crates.io/api/v1/crates/wasmkeep-sdk/$version") || { echo "crates.io has no wasmkeep-sdk $version"; return 1; }
    [ "$(jq -r .version.yanked <<<"$body")" = false ] || { echo "wasmkeep-sdk $version is yanked"; return 1; }
    echo "wasmkeep-sdk $version"
  }
  goproxy_check() {
    curl -fsS -A "$ua" "https://proxy.golang.org/github.com/wasmkeep/wasmkeep/sdks/go/@v/v$version.info" \
      || { echo "the Go proxy has no sdks/go v$version"; return 1; }
  }
  sumdb_check() {
    curl -fsS -A "$ua" "https://sum.golang.org/lookup/github.com/wasmkeep/wasmkeep/sdks/go@v$version" | head -2 | tr '\n' ' ' \
      || { echo "sum.golang.org has no sdks/go v$version"; return 1; }
  }
  ghcr_check() {
    local token code
    token=$(curl -fsS -A "$ua" "https://ghcr.io/token?scope=repository:wasmkeep/wasmkeep:pull" | jq -r .token) \
      || { echo "no anonymous ghcr.io token"; return 1; }
    code=$(curl -sS -o /dev/null -w '%{http_code}' -I -A "$ua" -H "Authorization: Bearer $token" \
      -H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json' \
      "https://ghcr.io/v2/wasmkeep/wasmkeep/manifests/$version")
    [ "$code" = 200 ] || { echo "ghcr.io/wasmkeep/wasmkeep:$version answered $code"; return 1; }
    echo "ghcr.io/wasmkeep/wasmkeep:$version"
  }
  tarball_check() {
    local file="wasmkeep-$version-x86_64-unknown-linux-gnu.tar.gz" got
    [ "$(uname -sm)" = "Linux x86_64" ] || { echo "runs the x86_64 Linux binary: not on $(uname -sm)"; return 1; }
    gh release download "v$version" --repo "$REPO" --pattern "$file" --pattern SHA256SUMS --dir "$dir" >/dev/null \
      || { echo "cannot download $file"; return 1; }
    (cd "$dir" && grep -F "  $file" SHA256SUMS | sha256sum -c --quiet -) || { echo "$file: SHA-256 differs from SHA256SUMS"; return 1; }
    tar -xzf "$dir/$file" -C "$dir"
    got=$("$dir/${file%.tar.gz}/wasmkeep" --version) || { echo "wasmkeep --version failed"; return 1; }
    [[ $got == *" $version" && $got != *+* ]] || { echo "wasmkeep --version says '$got'"; return 1; }
    echo "$got (SHA-256 as in SHA256SUMS)"
  }
  dir=$(mktemp -d)
  trap 'rm -rf "$dir"' EXIT
  check npm npm_check
  check PyPI pypi_check
  check crates.io crates_check
  check "Go proxy" goproxy_check
  check "Go sumdb" sumdb_check
  check ghcr.io ghcr_check
  check tarball tarball_check
  [ "$failed" = 0 ] || die "verify: something above is not there yet, or is wrong"
  say "$version is everywhere"
}

"$step"
