# 0004. A CLA, so the project can also be licensed commercially

- Status: accepted
- Date: 2026-11-02
- Note (2026-12-08): the CLA check is now an in-repo workflow
  (`.github/workflows/cla.yml`) with the same comment-to-sign flow and the
  same signature store, because from 2026-12-02 GitHub blocks
  `pull_request_target`, which the CLA Assistant Lite action needs, on public
  repositories by default. It checks every commit author, not only the pull
  request's author.
- Note (2026-12-09): the check moved to trusted code, so a pull request
  can no longer change its own check. It is a commit status,
  `cla/verified`, published on each pull request's head commit by a
  `pull_request_target` job and by the signing job, both running
  `.github/workflows/cla.yml` and `.github/cla/cla.sh` from the base
  branch, never the pull request's code, which they read through the API
  only. Running it needs the repository's Actions policy to allow
  `pull_request_target`. See "Enforcement" below.

## Context

The project had to choose between a CLA and a DCO. A DCO is friendlier: a
contributor certifies they have the right to submit their work, under the
project's license. A CLA also grants the maintainer direct, broader rights
from each contributor, including licensing the whole codebase under other
terms. I decided the project should keep the option to offer commercial
licenses, so it asks for a CLA.

## Decision

- Contributors sign an individual CLA ([CLA.md](../../CLA.md)) granting
  copyright and patent licenses that allow distribution under any terms,
  including commercial ones. Contributors keep their copyright.
- The core stays Apache-2.0; the CLA promises that accepted contributions stay
  available under Apache-2.0 (no relicensing *away* from open source).
- Enforcement by a CLA check on pull requests (first the CLA Assistant Lite
  GitHub Action, now an in-repo workflow; see "Enforcement"): a contributor signs once by posting a comment, and the signature
  is recorded in the repository. A corporate CLA is added when the first
  company contributes.

## Enforcement (2026-12-09)

- **Who must sign.** Every commit author of a pull request, read through
  the API across all its commits (at most 250; a longer pull request
  fails and is split or squashed), and its opener, deduplicated by GitHub
  account id. Exempt, by account id: the maintainer and Dependabot. Any
  other bot fails, since a bot cannot sign; a maintainer exempts it in
  the workflow. A commit whose author email maps to no GitHub account
  fails, and the run summary tells its author to link the email or amend
  the commit.
- **Co-authors.** Each `Co-authored-by:` trailer of a commit is a
  contributor too. A trailer maps to an account only through a GitHub
  no-reply address that carries the account id
  (`ID+login@users.noreply.github.com`), since other addresses cannot be
  mapped reliably; that account must be exempt or have signed. Any other
  trailer fails the check: the co-author signs by comment and the
  trailer is rewritten with their no-reply address, or the trailer is
  removed.
- **A shared head.** The status is stored on a commit, not on a pull
  request, so before publishing on a commit the check takes the union of
  the contributors of every open pull request whose head is that commit
  (each one's opener and the commits of its own range), and passes only
  if all of them do.
- **Fail closed.** Every read is checked: a listing whose length differs
  from the pull request's commit count, or a head that moved before the
  status is published, publishes nothing from that snapshot and the
  check starts again. A read that fails, a store that cannot be read, or
  a state that keeps changing publishes `error`, never `success`, and a
  maintainer comments `recheck`.
- **Where it runs.** Only from trusted code: a `pull_request_target` job
  that never checks out or runs the pull request's code, and a comment
  job, both from the base branch, with the script fetched through the API
  at the commit the workflow runs from. The result is the commit status
  `cla/verified` on the head commit, `error` when the signature store
  cannot be read, has the wrong shape, or a read was incomplete. `.github/CODEOWNERS` covers the
  workflows, the script, `CLA.md` and itself.
- **Signing.** A comment with the exact phrase on an open pull request,
  from a person (comments from bots and on closed pull requests start
  nothing). The record goes to `signatures/cla.json` on the
  `cla-signatures` branch, in CLA Assistant Lite's shape (`name`, `id`,
  `comment_id`, `created_at`, `repoId`, `pullRequestNo`) plus the comment
  URL and the revision signed (`claDocument`: path, git blob sha, sha-256
  of `CLA.md`, version line). Older records without them stay valid. The
  store's shape is checked before every read and write. A write that
  lost a race (the file changed since it was read) is retried; any other
  failure is reported with its HTTP status.
- **After a signature**, the signing job evaluates again, directly, every
  open pull request the signer opened, authored or co-authored a commit
  in; no pull
  request workflow is re-run. An evaluation that saw the store change
  while it ran evaluates again, so a check that read the store just
  before a signature does not leave a stale failure. `recheck` evaluates
  one pull request on demand.
- **Concurrency.** Signatures queue in one group and are never cancelled
  or replaced; evaluations have a group per pull request.
- **What the repository settings add** (applied by the maintainer, in
  this order): an Actions policy that allows `pull_request_target` (until
  then the check's runs end in a startup failure, while signing and
  `recheck`, which run on comments, work), `cla/verified` as a required
  status on `main`, with GitHub Actions as its expected source,
  code-owner review on `main`, and protection of the
  `cla-signatures` branch.

## Consequences

- Some contributors avoid CLAs; the friction is one comment on the first pull
  request, and the reason is stated plainly in CONTRIBUTING.
- The name is protected separately ([TRADEMARK.md](../../TRADEMARK.md)).
