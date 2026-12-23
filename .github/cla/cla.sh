#!/usr/bin/env bash
# The CLA check and the signature store (.github/workflows/cla.yml,
# ADR 0004). It runs only from the commit the workflow runs from, fetched
# through the API, never from a pull request's checkout: it reads pull
# requests and their commits through the API and runs none of their code.
#
#   cla.sh check PR     evaluate the head commit of one pull request and
#                       publish the commit status `cla/verified` on it
#   cla.sh sign         record the commenter's signature, then evaluate the
#                       pull request signed on and the other open ones the
#                       commenter opened, authored or co-authored a commit in
#   cla.sh queue        for a merge queue entry: evaluate the pull request
#                       it was made for, as `check` does, and publish each
#                       status on the entry's commit too, where the queue
#                       reads the required checks
#
# Environment: GH_TOKEN, REPO (owner/name), SCRIPT_REF (the commit the
# workflow runs from), SIGNATURES_BRANCH, SIGNATURES_PATH, CLA_PATH,
# EXEMPT_IDS (account ids, space-separated), PHRASE, RUN_URL; for `sign`
# also PR, NAME, USER_ID, COMMENT_ID, COMMENT_URL, CREATED_AT, REPO_ID; for
# `queue` also QUEUE_REF (the entry's branch,
# refs/heads/gh-readonly-queue/main/pr-N-SHA, where SHA is the entry's
# base on main, not the pull request's head) and QUEUE_SHA (its commit).
# Event fields arrive only through these variables, never in the script's
# text.
#
# Every API call and every jq step is checked explicitly, since the
# functions also run where `set -e` does not apply (`f || rc=1`): data that
# could not be read completely never yields a success.
set -euo pipefail

CONTEXT=cla/verified
# `queue` only: the merge queue entry's commit, which gets each status the
# pull request's head gets.
MIRROR=""
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

summary() {
  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then cat >> "$GITHUB_STEP_SUMMARY"; else cat; fi
}

# Retry only temporary gateway failures on reads. Buffer each entire response:
# a paginated read can fail after printing pages, which must not be combined
# with the next attempt. Writes keep their existing, explicit conflict policy.
api_read() {
  local dir attempt rc
  dir=$(mktemp -d "$work/read.XXXXXX") || return 1
  for attempt in 1 2 3; do
    if gh api -X GET "$@" > "$dir/out" 2> "$dir/err"; then
      cat "$dir/err" >&2
      rc=0
      cat "$dir/out" || rc=$?
      rm -rf "$dir"
      return "$rc"
    else
      rc=$?
    fi
    if [ "$attempt" -eq 3 ] || ! grep -Eq 'HTTP (502|503|504)([^0-9]|$)' "$dir/err"; then
      cat "$dir/err" >&2
      rm -rf "$dir"
      return "$rc"
    fi
    echo "GitHub read temporarily unavailable; retrying ($attempt/2)." >&2
    if ! sleep "$attempt"; then rm -rf "$dir"; return 1; fi
  done
}

# A store is an object whose signedContributors is an array of records, each
# with a positive integer id and a string name; the other known fields, when
# present, have their type. Records written before the CLA revision was kept
# (CLA Assistant Lite's, and the first in-repo ones) stay valid.
valid_store() {
  jq -e '
    def int: type == "number" and . == floor and . > 0;
    def opt(f; t): (has(f) | not) or (.[f] | t);
    type == "object"
    and (.signedContributors | type == "array")
    and all(.signedContributors[];
      type == "object"
      and (.id | int)
      and (.name | type == "string" and length > 0)
      and opt("comment_id"; int)
      and opt("repoId"; int)
      and opt("pullRequestNo"; int)
      and opt("created_at"; type == "string")
      and opt("comment_url"; type == "string")
      and opt("claDocument"; type == "object"
        and opt("path"; type == "string")
        and opt("sha"; type == "string")
        and opt("sha256"; type == "string" and test("^[0-9a-f]{64}$"))
        and opt("version"; type == "string")))
    and ([.signedContributors[].id] | length == (unique | length))
  ' "$1" > /dev/null 2>&1
}

# Reads the store into $work/cla.json and its blob sha into $work/store.sha.
# Returns 1 with the reason in $work/store.err when it cannot be read or is
# not a valid store.
read_store() {
  if ! api_read "repos/$REPO/contents/$SIGNATURES_PATH?ref=$SIGNATURES_BRANCH" \
      > "$work/store.json" 2> "$work/store.api"; then
    echo "the signature store ($SIGNATURES_PATH on $SIGNATURES_BRANCH) could not be read: $(tail -n 1 "$work/store.api")" > "$work/store.err"
    return 1
  fi
  if ! jq -er '.sha | strings' "$work/store.json" > "$work/store.sha" 2> /dev/null \
      || ! jq -er '.content | strings' "$work/store.json" 2> /dev/null | base64 -d > "$work/cla.json" 2> /dev/null \
      || ! valid_store "$work/cla.json"; then
    echo "the signature store ($SIGNATURES_PATH on $SIGNATURES_BRANCH) does not have the expected shape" > "$work/store.err"
    return 1
  fi
}

post_status() { # sha state description
  if ! jq -n --arg state "$2" --arg description "${3:0:140}" --arg context "$CONTEXT" \
       --arg target_url "${RUN_URL:-}" \
       '{state: $state, description: $description, context: $context}
        + (if $target_url == "" then {} else {target_url: $target_url} end)' > "$work/status.json" \
     || ! gh api -X POST "repos/$REPO/statuses/$1" --input "$work/status.json" > /dev/null; then
    echo "::error::Could not publish $CONTEXT ($2) on ${1:0:12}."
    return 1
  fi
  echo "$CONTEXT on ${1:0:12}: $2 ($3)"
  if [ -n "$MIRROR" ] && [ "$MIRROR" != "$1" ]; then
    if ! gh api -X POST "repos/$REPO/statuses/$MIRROR" --input "$work/status.json" > /dev/null; then
      echo "::error::Could not publish $CONTEXT ($2) on the merge queue entry ${MIRROR:0:12}."
      return 1
    fi
    echo "$CONTEXT on the merge queue entry ${MIRROR:0:12}: $2 ($3)"
  fi
}

# A status on the merge queue entry's commit alone, for an entry whose pull
# request is not the one queued, or cannot be evaluated.
post_queue() { # state description
  local entry=$MIRROR
  MIRROR=""
  post_status "$entry" "$1" "$2"
}

# An error status: the check could not finish, so the commit is neither
# passed nor failed on its contributors. A maintainer comments `recheck`.
post_error() { # sha description
  post_status "$1" error "$2 A maintainer comments recheck to run it again." || true
}

# One commit per line: its sha, its author's account (null when the author
# email maps to none) and its Co-authored-by trailers. A trailer maps to an
# account only through a GitHub no-reply address that carries the account
# id (ID+login@users.noreply.github.com); any other trailer maps to none.
COMMITS_JQ='.[] | {
  sha: .sha,
  id: (.author.id // null), login: (.author.login // null), type: (.author.type // null),
  coauthors: [.commit.message // "" | split("\n")[]
    | select(test("^\\s*co-authored-by\\s*:"; "i"))
    | (capture("^\\s*co-authored-by\\s*:\\s*(?<name>[^<]*?)\\s*<(?<email>[^>]*)>\\s*$"; "i")
       // {name: sub("^\\s*co-authored-by\\s*:\\s*"; ""; "i"), email: ""})
    | . + ((.email | capture("^(?<id>[0-9]+)\\+(?<login>[^@]+)@users\\.noreply\\.github\\.com$"; "i"))
           // {id: null, login: null})
    | {name, id: (if .id == null then null else (.id | tonumber) end), login,
       type: (if (.login // "") | endswith("[bot]") then "Bot" else "User" end)}]
}'

# Collects, into $work/contributors.jsonl, the contributors of every open
# pull request whose head is $head, the given one included. The status is
# stored on the commit, not on a pull request, so it must hold for each
# pull request that shows it: their openers and the commits of each one's
# range, which differ when two pull requests share a head. Each listing is
# checked against the pull request's commit count and its head.
# Returns 0 when complete, 2 when a head moved (evaluate again), 3 when a
# pull request has more commits than the API lists (250), 1 on any other
# failure, with the reason in $work/why.
collect() { # pr head
  local pr=$1 head=$2 q count listed
  : > "$work/contributors.jsonl"
  if ! api_read --paginate "repos/$REPO/pulls?state=open&per_page=100" \
       --jq '.[] | "\(.number) \(.head.sha)"' > "$work/open_heads.txt"; then
    echo "the list of open pull requests could not be read" > "$work/why"; return 1
  fi
  { echo "$pr"; awk -v h="$head" '$2 == h { print $1 }' "$work/open_heads.txt"; } \
    | sort -un > "$work/sharing.txt"
  while read -r q; do
    if ! api_read "repos/$REPO/pulls/$q" > "$work/q.json" \
       || ! jq -e '(.head.sha | strings) and (.commits | numbers) and (.user.id | numbers)' "$work/q.json" > /dev/null; then
      echo "pull request #$q could not be read" > "$work/why"; return 1
    fi
    if [ "$(jq -r '.state' "$work/q.json")" != open ]; then
      [ "$q" = "$pr" ] && { echo "#$pr was closed" > "$work/why"; return 2; }
      continue
    fi
    if [ "$(jq -r '.head.sha' "$work/q.json")" != "$head" ]; then
      [ "$q" = "$pr" ] && { echo "the head of #$q moved" > "$work/why"; return 2; }
      continue   # it no longer shows this commit
    fi
    count=$(jq -r '.commits' "$work/q.json")
    if [ "$count" -gt 250 ]; then
      echo "#$q has $count commits; the check reads at most 250" > "$work/why"; return 3
    fi
    if ! api_read --paginate "repos/$REPO/pulls/$q/commits?per_page=100" --jq "$COMMITS_JQ" \
         > "$work/commits.jsonl"; then
      echo "the commits of #$q could not be read completely" > "$work/why"; return 1
    fi
    if ! listed=$(jq -s 'length' "$work/commits.jsonl"); then
      echo "the commits of #$q could not be parsed" > "$work/why"; return 1
    fi
    if [ "$listed" -ne "$count" ] \
       || ! jq -se --arg head "$head" 'any(.[]; .sha == $head)' "$work/commits.jsonl" > /dev/null; then
      echo "the commits listed for #$q ($listed) do not match the pull request ($count commits, head ${head:0:12})" > "$work/why"
      return 2
    fi
    if ! jq -c '{kind: "opener", id: .user.id, login: .user.login, type: .user.type}' "$work/q.json" >> "$work/contributors.jsonl" \
       || ! jq -c '{kind: "author", id, login, type, sha},
                   (.sha as $sha | .coauthors[] | {kind: "coauthor", id, login, type, name, sha: $sha})' \
              "$work/commits.jsonl" >> "$work/contributors.jsonl"; then
      echo "the commits of #$q could not be parsed" > "$work/why"; return 1
    fi
  done < "$work/sharing.txt"
}

# Judges $work/contributors.jsonl against the store into $work/result.json:
# unlinked: short shas of commits whose author maps to no account;
# unmapped: co-author trailers that map to no account;
# bots: bot accounts not exempt (they cannot sign);
# unsigned: people neither exempt nor in the store, matched by account id.
# The names are for the summary, which is Markdown: a trailer's text is its
# author's, so all but an account's own form is shown as code, cut short.
judge() {
  jq -n --slurpfile c "$work/contributors.jsonl" --slurpfile cla "$work/cla.json" \
    --arg exempt "${EXEMPT_IDS:-}" '
    def code: gsub("[`\\p{C}]"; "?") | .[0:80] | if . == "" then "(no name)" else "`\(.)`" end;
    def account: if test("\\A[A-Za-z0-9_-]+(\\[bot\\])?\\z") then "@\(.)" else code end;
    ($exempt | split(" ") | map(select(. != "") | tonumber)) as $exempt
    | ([$cla[0].signedContributors[].id]) as $signed
    | ([$c[] | select(.id != null)] | unique_by(.id)
       | map(select(.id as $i | $exempt | index([$i]) | not))) as $rest
    | {
        unlinked: [$c[] | select(.kind == "author" and .id == null) | .sha[0:12]] | unique,
        unmapped: [$c[] | select(.kind == "coauthor" and .id == null)
                   | "\(.name | code) (commit \(.sha[0:12]))"] | unique,
        bots: [$rest[] | select(.type == "Bot") | .login | account],
        unsigned: [$rest[] | select(.type != "Bot")
                   | select(.id as $i | $signed | index([$i]) | not) | .login | account]
      }' > "$work/result.json"
}

# Evaluates the head commit of one pull request against the store and
# publishes the status on it. A signature can land while this runs: after
# publishing, the store is read again, and the evaluation repeats if it
# moved, so the last status published matches the last store. Nothing is
# published from a snapshot that changed under it; a check that cannot
# finish publishes an error.
evaluate() { # pr
  local pr=$1 attempt head state now store_sha rc
  for attempt in 1 2 3 4 5; do
    if ! api_read "repos/$REPO/pulls/$pr" > "$work/pr.json" \
       || ! state=$(jq -er '.state | strings' "$work/pr.json") \
       || ! head=$(jq -er '.head.sha | strings' "$work/pr.json"); then
      echo "::error title=CLA not checked::#$pr could not be read."
      if [ -n "$MIRROR" ]; then
        post_queue error "CLA not checked: #$pr could not be read." || true
      fi
      return 1
    fi
    if [ "$state" != open ]; then
      echo "#$pr is $state: not evaluated."
      if [ -n "$MIRROR" ]; then
        post_queue failure "CLA: #$pr is $state, so its merge queue entry is not checked." || true
        return 1
      fi
      return 0
    fi
    if ! read_store; then
      post_error "$head" "CLA not checked: the signature store is unreadable."
      echo "::error title=CLA not checked::#$pr: $(cat "$work/store.err")."
      return 1
    fi
    store_sha=$(cat "$work/store.sha")
    rc=0
    collect "$pr" "$head" || rc=$?
    case "$rc" in
      0) ;;
      2) echo "#$pr: $(cat "$work/why"); evaluating again."; continue ;;
      3)
        post_status "$head" failure "CLA not checked: more than 250 commits. Squash or split the pull request." || return 1
        printf '## Contributor License Agreement\n\n%s. Squash or split it.\n' "$(cat "$work/why")" | summary
        return 0
        ;;
      *)
        post_error "$head" "CLA not checked: GitHub could not be read completely."
        echo "::error title=CLA not checked::#$pr: $(cat "$work/why")."
        return 1
        ;;
    esac
    if ! judge; then
      post_error "$head" "CLA not checked: the contributors could not be judged."
      return 1
    fi
    # The head must still be the one judged, right before publishing.
    if ! now=$(api_read "repos/$REPO/pulls/$pr" --jq '.head.sha'); then
      post_error "$head" "CLA not checked: the pull request could not be read again."
      return 1
    fi
    if [ "$now" != "$head" ]; then
      echo "#$pr: the head moved while it was evaluated; evaluating again."
      continue
    fi
    if jq -e '.unlinked == [] and .unmapped == [] and .bots == [] and .unsigned == []' "$work/result.json" > /dev/null; then
      post_status "$head" success "Every contributor has signed the CLA or is exempt." || return 1
    else
      report "$pr" "$head" || return 1
    fi
    # Published; check that the store did not move meanwhile.
    if ! read_store; then
      post_error "$head" "CLA check unconfirmed: the signature store could not be read again."
      echo "::error title=CLA not checked::#$pr: $(cat "$work/store.err")."
      return 1
    fi
    if [ "$(cat "$work/store.sha")" = "$store_sha" ]; then
      return 0
    fi
    echo "#$pr: the store moved while it was evaluated; evaluating again."
  done
  if [ -n "${head:-}" ]; then
    post_error "$head" "CLA check unconfirmed: the pull request or the store kept changing."
  fi
  echo "::error title=CLA not checked::#$pr: the pull request or the store kept changing."
  return 1
}

report() { # pr head
  local pr=$1 head=$2 n_unsigned n_bots n_unlinked n_unmapped what=() description list
  n_unsigned=$(jq '.unsigned | length' "$work/result.json") || return 1
  n_bots=$(jq '.bots | length' "$work/result.json") || return 1
  n_unlinked=$(jq '.unlinked | length' "$work/result.json") || return 1
  n_unmapped=$(jq '.unmapped | length' "$work/result.json") || return 1
  if [ "$n_unsigned" -gt 0 ]; then what+=("$n_unsigned unsigned"); fi
  if [ "$n_bots" -gt 0 ]; then what+=("$n_bots bot not exempt"); fi
  if [ "$n_unlinked" -gt 0 ]; then what+=("$n_unlinked commit with no linked account"); fi
  if [ "$n_unmapped" -gt 0 ]; then what+=("$n_unmapped co-author not mapped"); fi
  list=$(printf '%s, ' "${what[@]}")
  list=${list%, }
  if [ "$n_unsigned" -gt 0 ]; then
    description="CLA: $list. To sign, comment the phrase in CONTRIBUTING; Details says who and how."
  else
    description="CLA: $list. Details says what to do."
  fi
  post_status "$head" failure "$description" || return 1
  local cla_url="https://github.com/$REPO/blob/main/$CLA_PATH"
  {
    echo "## Contributor License Agreement (#$pr)"
    echo
    jq -r '.unsigned[] | "- \(.) has not signed the CLA yet."' "$work/result.json"
    jq -r '.bots[] | "- \(.) is a bot that is not exempt; bots cannot sign, so a maintainer has to exempt it."' "$work/result.json"
    jq -r '.unlinked[] | "- Commit \(.) has an author email linked to no GitHub account, so its author cannot be checked."' "$work/result.json"
    jq -r '.unmapped[] | "- The Co-authored-by trailer of \(.) does not name a GitHub account through its no-reply address, so the co-author cannot be checked."' "$work/result.json"
    echo
    if [ "$n_unsigned" -gt 0 ]; then
      echo "To sign, read the [CLA]($cla_url), then post this exact comment on the pull request (each person listed, co-authors included):"
      echo
      echo "    $PHRASE"
      echo
    fi
    if [ "$n_unlinked" -gt 0 ]; then
      echo "For a commit with no linked account, add its author email to the author's GitHub account (Settings, Emails), or amend the commit with an email that is, and push again."
      echo
    fi
    if [ "$n_unmapped" -gt 0 ]; then
      echo "For a co-author, write the trailer with the co-author's GitHub no-reply address (\`Co-authored-by: Name <ID+login@users.noreply.github.com>\`, shown in their GitHub email settings) and have them sign by comment, or remove the trailer, and push again."
      echo
    fi
    echo "The check runs again after each signature and each push. To run it yourself (after linking an email, say), comment \`recheck\`."
  } | summary
  echo "::error title=CLA not signed::#$pr: unsigned $n_unsigned, bots not exempt $n_bots, commits with no linked account $n_unlinked, co-authors not mapped $n_unmapped. The run summary says what to do."
}

# The agreement revision being signed: CLA.md at the commit the workflow
# runs from (the default branch for a comment): its sha-256, its git blob
# sha and its "Version x.y." line when it has one.
cla_revision() {
  api_read "repos/$REPO/contents/$CLA_PATH?ref=$SCRIPT_REF" > "$work/doc.json" || return 1
  jq -er '.content | strings' "$work/doc.json" | base64 -d > "$work/cla.md" || return 1
  [ -s "$work/cla.md" ] || return 1
  jq -n --arg path "$CLA_PATH" --arg sha "$(jq -r '.sha' "$work/doc.json")" \
    --arg sha256 "$(sha256sum "$work/cla.md" | cut -d' ' -f1)" \
    --arg version "$(sed -n 's/^Version \([0-9][0-9.]*[0-9]\)\.\{0,1\}[[:space:]]*$/\1/p' "$work/cla.md" | head -n 1)" \
    '{path: $path, sha: $sha, sha256: $sha256} + (if $version == "" then {} else {version: $version} end)'
}

# Writes the signature, retrying only a real conflict: the file changed
# since it was read (409, or 422 naming the sha). Any other failure is
# reported with its HTTP status and message.
record() {
  local revision attempt sha status message=""
  if ! revision=$(cla_revision); then
    echo "::error::Could not record the signature of $NAME: $CLA_PATH could not be read."
    return 1
  fi
  for attempt in 1 2 3 4 5 6; do
    if ! read_store; then
      echo "::error::Could not record the signature of $NAME: $(cat "$work/store.err")."
      return 1
    fi
    sha=$(cat "$work/store.sha")
    if jq -e --argjson id "$USER_ID" 'any(.signedContributors[]; .id == $id)' "$work/cla.json" > /dev/null; then
      echo "$NAME has already signed."
      return 0
    fi
    # The fields CLA Assistant Lite wrote, kept so its records and readers
    # stay valid, then the comment URL and the CLA revision.
    if ! jq --arg name "$NAME" --argjson id "$USER_ID" --argjson comment_id "$COMMENT_ID" \
         --arg comment_url "$COMMENT_URL" --arg created_at "$CREATED_AT" \
         --argjson repoId "$REPO_ID" --argjson pr "$PR" --argjson revision "$revision" \
         '.signedContributors += [{name: $name, id: $id, comment_id: $comment_id,
           created_at: $created_at, repoId: $repoId, pullRequestNo: $pr,
           comment_url: $comment_url, claDocument: $revision}]' \
         "$work/cla.json" > "$work/new.json" \
       || ! valid_store "$work/new.json"; then
      echo "::error::Could not record the signature of $NAME: the new store would not have the expected shape."
      return 1
    fi
    if ! jq -n --arg message "@$NAME has signed the CLA in #$PR" \
         --arg content "$(base64 -w0 "$work/new.json")" --arg sha "$sha" --arg branch "$SIGNATURES_BRANCH" \
         '{message: $message, content: $content, sha: $sha, branch: $branch}' > "$work/body.json"; then
      echo "::error::Could not record the signature of $NAME: the update could not be prepared."
      return 1
    fi
    if gh api -X PUT "repos/$REPO/contents/$SIGNATURES_PATH" --input "$work/body.json" \
        > /dev/null 2> "$work/put.err"; then
      echo "Recorded the signature of $NAME."
      return 0
    fi
    status=$(grep -o 'HTTP [0-9][0-9][0-9]' "$work/put.err" | tail -n 1 | cut -d' ' -f2 || true)
    message=$(head -n 1 "$work/put.err")
    case "$status" in
      409) ;;
      422) grep -qi 'sha' "$work/put.err" || status="422 (not a conflict)" ;;
      *) status="${status:-no HTTP status}" ;;
    esac
    case "$status" in
      409|422)
        echo "The signature file changed since it was read (HTTP $status); trying again."
        sleep $((attempt * 2 + RANDOM % 3))
        ;;
      403|404)
        echo "::error::Could not record the signature of $NAME: HTTP $status, $message. The token cannot write $SIGNATURES_PATH on $SIGNATURES_BRANCH (missing permission, branch protection, or no such branch)."
        return 1
        ;;
      *)
        echo "::error::Could not record the signature of $NAME: HTTP $status, $message."
        return 1
        ;;
    esac
  done
  echo "::error::Could not record the signature of $NAME: the file still conflicted after 6 attempts ($message). Comment the phrase again."
  return 1
}

# The other open pull requests the signer opened, authored or co-authored
# (by a no-reply trailer) a commit in, one per line in $work/signer_prs.
# Each listing is read whole before it is searched; a listing that fails
# returns 1.
signer_prs() {
  : > "$work/signer_prs"
  api_read --paginate "repos/$REPO/pulls?state=open&per_page=100" \
    --jq '.[] | "\(.number) \(.user.id)"' > "$work/open.txt" || return 1
  local number opener
  while read -r number opener; do
    [ "$number" = "$PR" ] && continue
    if [ "$opener" = "$USER_ID" ]; then
      echo "$number" >> "$work/signer_prs"
      continue
    fi
    api_read --paginate "repos/$REPO/pulls/$number/commits?per_page=100" --jq "$COMMITS_JQ" \
      > "$work/signer_commits.jsonl" || return 1
    if jq -se --argjson id "$USER_ID" 'any(.[]; .id == $id or any(.coauthors[]; .id == $id))' \
         "$work/signer_commits.jsonl" > /dev/null; then
      echo "$number" >> "$work/signer_prs"
    fi
  done < "$work/open.txt"
}

case "${1:-}" in
  check)
    evaluate "${2:?usage: cla.sh check PR}"
    ;;
  queue)
    # The entry's branch names the pull request; a branch of any other
    # shape fails the entry. Its SHA is the entry's base, not the pull
    # request's head: the pull request's current head is evaluated, and
    # GitHub takes a pull request out of the queue when its head changes.
    [[ ${QUEUE_SHA:-} =~ ^[0-9a-f]{40}$ ]] || { echo "::error::QUEUE_SHA is not a commit id."; exit 1; }
    MIRROR=$QUEUE_SHA
    if [[ ${QUEUE_REF:-} =~ ^refs/heads/gh-readonly-queue/[^/]+/pr-([0-9]+)-([0-9a-f]{40})$ ]]; then
      evaluate "${BASH_REMATCH[1]}"
    else
      post_queue failure "CLA: the merge queue entry's branch names no pull request." || true
      echo "::error title=CLA not checked::${QUEUE_REF:-(none)} is not a merge queue entry's branch."
      exit 1
    fi
    ;;
  sign)
    if ! state=$(api_read "repos/$REPO/pulls/$PR" --jq '.state'); then
      echo "::error::#$PR could not be read: nothing recorded."
      exit 1
    fi
    if [ "$state" != open ]; then
      echo "#$PR is not open: nothing recorded."
      exit 0
    fi
    if ! record; then
      if head=$(api_read "repos/$REPO/pulls/$PR" --jq '.head.sha'); then
        post_error "$head" "CLA: the signature of $NAME could not be recorded; comment the phrase again."
      fi
      exit 1
    fi
    # The pull request signed on first, then the signer's others.
    rc=0
    evaluate "$PR" || rc=1
    if ! signer_prs; then
      echo "::error::The signer's other open pull requests could not be listed; comment recheck on them."
      exit 1
    fi
    while read -r n; do
      evaluate "$n" < /dev/null || rc=1
    done < "$work/signer_prs"
    exit "$rc"
    ;;
  *)
    echo "usage: cla.sh check PR | cla.sh sign | cla.sh queue" >&2
    exit 2
    ;;
esac
