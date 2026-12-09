#!/usr/bin/env bash
# The CLA check and the signature store (.github/workflows/cla.yml,
# ADR 0004). It runs only from the commit the workflow runs from, fetched
# through the API, never from a pull request's checkout: it reads pull
# requests and their commits through the API and runs none of their code.
#
#   cla.sh check PR     evaluate one pull request and publish the commit
#                       status `cla/verified` on its head commit
#   cla.sh sign         record the commenter's signature, then evaluate the
#                       pull request signed on and the other open ones the
#                       commenter opened or authored a commit in
#
# Environment: GH_TOKEN, REPO (owner/name), SCRIPT_REF (the commit the
# workflow runs from), SIGNATURES_BRANCH, SIGNATURES_PATH, CLA_PATH,
# EXEMPT_IDS (account ids, space-separated), PHRASE, RUN_URL; for `sign`
# also PR, NAME, USER_ID, COMMENT_ID, COMMENT_URL, CREATED_AT, REPO_ID.
# Event fields arrive only through these variables, never in the script's
# text.
set -euo pipefail

CONTEXT=cla/verified
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

summary() {
  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then cat >> "$GITHUB_STEP_SUMMARY"; else cat; fi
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
  if ! gh api "repos/$REPO/contents/$SIGNATURES_PATH?ref=$SIGNATURES_BRANCH" \
      > "$work/store.json" 2> "$work/store.api"; then
    echo "the signature store ($SIGNATURES_PATH on $SIGNATURES_BRANCH) could not be read: $(tail -n 1 "$work/store.api")" > "$work/store.err"
    return 1
  fi
  jq -r '.sha' "$work/store.json" > "$work/store.sha"
  if ! jq -r '.content' "$work/store.json" | base64 -d > "$work/cla.json" 2> /dev/null \
      || ! valid_store "$work/cla.json"; then
    echo "the signature store ($SIGNATURES_PATH on $SIGNATURES_BRANCH) does not have the expected shape" > "$work/store.err"
    return 1
  fi
}

post_status() { # sha state description
  jq -n --arg state "$2" --arg description "${3:0:140}" --arg context "$CONTEXT" \
     --arg target_url "${RUN_URL:-}" \
     '{state: $state, description: $description, context: $context}
      + (if $target_url == "" then {} else {target_url: $target_url} end)' > "$work/status.json"
  gh api -X POST "repos/$REPO/statuses/$1" --input "$work/status.json" > /dev/null
  echo "$CONTEXT on ${1:0:12}: $2 ($3)"
}

# Evaluates one pull request against the store and publishes the status on
# its head commit. A signature can land while this runs: after publishing,
# the store and the head are read again, and the evaluation repeats if
# either moved, so the last status published matches the last store.
evaluate() { # pr
  local pr=$1 attempt head state commits store_sha
  for attempt in 1 2 3 4 5; do
    gh api "repos/$REPO/pulls/$pr" > "$work/pr.json"
    state=$(jq -r '.state' "$work/pr.json")
    head=$(jq -r '.head.sha' "$work/pr.json")
    commits=$(jq -r '.commits' "$work/pr.json")
    if [ "$state" != open ]; then
      echo "#$pr is $state: not evaluated."
      return 0
    fi
    if ! read_store; then
      post_status "$head" error "CLA not checked: the signature store is unreadable. A maintainer has to fix it."
      echo "::error title=CLA not checked::#$pr: $(cat "$work/store.err")."
      return 1
    fi
    store_sha=$(cat "$work/store.sha")
    # The commits endpoint lists at most 250 commits; a partial list is not
    # checked.
    if [ "$commits" -gt 250 ]; then
      post_status "$head" failure "CLA not checked: more than 250 commits. Squash or split the pull request."
      printf '## Contributor License Agreement\n\n#%s has %s commits; the check reads at most 250. Squash or split it.\n' "$pr" "$commits" | summary
    else
      gh api --paginate "repos/$REPO/pulls/$pr/commits?per_page=100" \
        --jq '.[] | {sha: .sha, id: (.author.id // null), login: (.author.login // null), type: (.author.type // null)}' \
        > "$work/commits.jsonl"
      # unlinked: short shas of commits whose author maps to no account;
      # bots: bot accounts not exempt (they cannot sign);
      # unsigned: people neither exempt nor in the store.
      # The opener counts as a contributor too. Accounts are matched by id.
      jq -n --slurpfile commits "$work/commits.jsonl" --slurpfile cla "$work/cla.json" \
        --slurpfile pr "$work/pr.json" --arg exempt "${EXEMPT_IDS:-}" '
        ($exempt | split(" ") | map(select(. != "") | tonumber)) as $exempt
        | ([$cla[0].signedContributors[].id]) as $signed
        | ([$pr[0].user | {id, login, type}]
           + [$commits[] | select(.id != null) | {id, login, type}]
           | unique_by(.id)
           | map(select(.id as $i | $exempt | index([$i]) | not))) as $rest
        | {
            unlinked: [$commits[] | select(.id == null) | .sha[0:12]] | unique,
            bots: [$rest[] | select(.type == "Bot") | .login],
            unsigned: [$rest[] | select(.type != "Bot")
                       | select(.id as $i | $signed | index([$i]) | not) | .login]
          }' > "$work/result.json"
      if jq -e '.unlinked == [] and .bots == [] and .unsigned == []' "$work/result.json" > /dev/null; then
        post_status "$head" success "Every contributor has signed the CLA or is exempt."
      else
        report "$pr"
      fi
    fi
    # Published; check that nothing moved meanwhile.
    if ! read_store; then
      echo "::warning::#$pr: the store could not be read again after publishing: $(cat "$work/store.err")."
      return 0
    fi
    if [ "$(cat "$work/store.sha")" = "$store_sha" ] \
        && [ "$(gh api "repos/$REPO/pulls/$pr" --jq '.head.sha')" = "$head" ]; then
      return 0
    fi
    echo "#$pr: the store or the head moved while it was evaluated; evaluating again."
  done
  echo "::warning::#$pr: the store or the head kept moving; comment recheck on the pull request."
}

report() { # pr
  local pr=$1 n_unsigned n_bots n_unlinked what=() description
  n_unsigned=$(jq '.unsigned | length' "$work/result.json")
  n_bots=$(jq '.bots | length' "$work/result.json")
  n_unlinked=$(jq '.unlinked | length' "$work/result.json")
  if [ "$n_unsigned" -gt 0 ]; then what+=("$n_unsigned unsigned"); fi
  if [ "$n_bots" -gt 0 ]; then what+=("$n_bots bot not exempt"); fi
  if [ "$n_unlinked" -gt 0 ]; then what+=("$n_unlinked commit with no linked account"); fi
  local list
  list=$(printf '%s, ' "${what[@]}")
  list=${list%, }
  if [ "$n_unsigned" -gt 0 ]; then
    description="CLA: $list. To sign, comment the phrase in CONTRIBUTING; Details says who and how."
  else
    description="CLA: $list. Details says what to do."
  fi
  post_status "$(jq -r '.head.sha' "$work/pr.json")" failure "$description"
  local cla_url="https://github.com/$REPO/blob/main/$CLA_PATH"
  {
    echo "## Contributor License Agreement (#$pr)"
    echo
    jq -r '.unsigned[] | "- @\(.) has not signed the CLA yet."' "$work/result.json"
    jq -r '.bots[] | "- @\(.) is a bot that is not exempt; bots cannot sign, so a maintainer has to exempt it."' "$work/result.json"
    jq -r '.unlinked[] | "- Commit \(.) has an author email linked to no GitHub account, so its author cannot be checked."' "$work/result.json"
    echo
    if [ "$n_unsigned" -gt 0 ]; then
      echo "To sign, read the [CLA]($cla_url), then post this exact comment on the pull request:"
      echo
      echo "    $PHRASE"
      echo
    fi
    if [ "$n_unlinked" -gt 0 ]; then
      echo "For a commit with no linked account, add its author email to the author's GitHub account (Settings, Emails), or amend the commit with an email that is, and push again."
      echo
    fi
    echo "The check runs again after each signature and each push. To run it yourself (after linking an email, say), comment \`recheck\`."
  } | summary
  echo "::error title=CLA not signed::#$pr: unsigned $n_unsigned, bots not exempt $n_bots, commits with no linked account $n_unlinked. The run summary says what to do."
}

# The agreement revision being signed: CLA.md at the commit the workflow
# runs from (the default branch for a comment): its sha-256, its git blob
# sha and its "Version x.y." line when it has one.
cla_revision() {
  gh api "repos/$REPO/contents/$CLA_PATH?ref=$SCRIPT_REF" > "$work/doc.json"
  jq -r '.content' "$work/doc.json" | base64 -d > "$work/cla.md"
  jq -n --arg path "$CLA_PATH" --arg sha "$(jq -r '.sha' "$work/doc.json")" \
    --arg sha256 "$(sha256sum "$work/cla.md" | cut -d' ' -f1)" \
    --arg version "$(sed -n 's/^Version \([0-9][0-9.]*[0-9]\)\.\{0,1\}[[:space:]]*$/\1/p' "$work/cla.md" | head -n 1)" \
    '{path: $path, sha: $sha, sha256: $sha256} + (if $version == "" then {} else {version: $version} end)'
}

# Writes the signature, retrying only a real conflict: the file changed
# since it was read (409, or 422 naming the sha). Any other failure is
# reported with its HTTP status and message.
record() {
  local revision attempt sha status message
  revision=$(cla_revision)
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
    jq --arg name "$NAME" --argjson id "$USER_ID" --argjson comment_id "$COMMENT_ID" \
       --arg comment_url "$COMMENT_URL" --arg created_at "$CREATED_AT" \
       --argjson repoId "$REPO_ID" --argjson pr "$PR" --argjson revision "$revision" \
       '.signedContributors += [{name: $name, id: $id, comment_id: $comment_id,
         created_at: $created_at, repoId: $repoId, pullRequestNo: $pr,
         comment_url: $comment_url, claDocument: $revision}]' \
       "$work/cla.json" > "$work/new.json"
    if ! valid_store "$work/new.json"; then
      echo "::error::Could not record the signature of $NAME: the new store would not have the expected shape."
      return 1
    fi
    jq -n --arg message "@$NAME has signed the CLA in #$PR" \
       --arg content "$(base64 -w0 "$work/new.json")" --arg sha "$sha" --arg branch "$SIGNATURES_BRANCH" \
       '{message: $message, content: $content, sha: $sha, branch: $branch}' > "$work/body.json"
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

# The other open pull requests the signer opened or authored a commit in,
# one per line in $work/signer_prs. Each listing is read
# whole before it is searched; a listing that fails fails the run.
signer_prs() {
  : > "$work/signer_prs"
  gh api --paginate "repos/$REPO/pulls?state=open&per_page=100" \
    --jq '.[] | "\(.number) \(.user.id)"' > "$work/open.txt"
  local number opener
  while read -r number opener; do
    [ "$number" = "$PR" ] && continue
    if [ "$opener" = "$USER_ID" ]; then
      echo "$number" >> "$work/signer_prs"
      continue
    fi
    gh api --paginate "repos/$REPO/pulls/$number/commits?per_page=100" \
      --jq '.[].author.id // empty' > "$work/authors.txt"
    if grep -qx "$USER_ID" "$work/authors.txt"; then
      echo "$number" >> "$work/signer_prs"
    fi
  done < "$work/open.txt"
}

case "${1:-}" in
  check)
    evaluate "${2:?usage: cla.sh check PR}"
    ;;
  sign)
    if [ "$(gh api "repos/$REPO/pulls/$PR" --jq '.state')" != open ]; then
      echo "#$PR is not open: nothing recorded."
      exit 0
    fi
    record
    # The pull request signed on first, then the signer's others.
    rc=0
    evaluate "$PR" || rc=1
    signer_prs
    while read -r n; do
      evaluate "$n" < /dev/null || rc=1
    done < "$work/signer_prs"
    exit "$rc"
    ;;
  *)
    echo "usage: cla.sh check PR | cla.sh sign" >&2
    exit 2
    ;;
esac
