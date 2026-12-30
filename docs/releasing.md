# Releasing

For maintainers. A release is a signed tag on a commit of `main`, or of a
release branch for a patch, that passed CI (see "What CI must pass"); two workflows do
the rest, and a person approves each step that cannot be undone.
`scripts/release.sh` runs the steps below in three commands, and nobody
starts a CI run by hand for a release.

## What a release is

| Part | Where | Made by |
| --- | --- | --- |
| Seven files: the Linux binaries (x86_64, aarch64; each with its SBOM), the components, the C and Zig SDKs, `SHA256SUMS` and its Sigstore bundle | the GitHub release | `.github/workflows/release.yml`, on the tag |
| The image, linux/amd64 and linux/arm64, signed | `ghcr.io/wasmkeep/wasmkeep:<version>` | `release.yml` |
| The [toolchain image](deploy/toolchain.md), linux/amd64 and linux/arm64, signed | `ghcr.io/wasmkeep/toolchain:<version>` | `release.yml` |
| The Rust SDK | crates.io, `wasmkeep-sdk` | `.github/workflows/publish.yml`, when the release is published |
| The TypeScript SDK | npm, `@wasmkeep/sdk` | `publish.yml` |
| The Python SDK | PyPI, `wasmkeep` | `publish.yml` |
| The Go SDK | this repository, tag `sdks/go/v<version>` | a maintainer, with the release's tag |
| The docs site | https://docs.wasmkeep.dev (GitHub Pages) | `.github/workflows/docs.yml`, when the release is published |

One version for all of it: the workspace version in `Cargo.toml`, which
every SDK manifest carries (`scripts/check-versions.py`).

## What CI must pass

Every push to `main` or to a `release/**` branch runs the full suite but
macOS: the tests on Linux x86_64 and arm64, both in shards, the
cluster suites as the next minor release, the simulations, the advisories,
every language, the S3 suites and the PostgreSQL suites. The
CI job `full suite` passes when every one of those jobs passed (a skipped
job counts against it). `release.yml`, `publish.yml` and
`scripts/release.sh tag` apply one rule, `scripts/ci-gate.sh`: among the
CI runs for the tagged commit on `main` or on the release branch of its
minor version, of any event, one has a `full suite` that passed. They wait
while such a run is still queued or in progress, and fail otherwise. A run
on any other branch, a pull request's included, does not count.

A release commit that is the version bump and nothing else does not wait
for a second full suite. `scripts/release_bump.py release-only` decides,
by path and by content: the commit has one parent, and its diff from it
holds only text files, each exactly as the bump from the parent's
version writes it (the manifests, the SDK versions, the release-pinned
links in the docs, the docs site's list), `Cargo.lock` files in which only
WasmKeep's own package versions moved, and the release's changelog, whose
text may change (`CHANGELOG.md`, `docs/changelog/unreleased.md`, and the
version's own pages, the only files it may add); every copy of the version
says the release's. The bump must be one the parent's CI already ran its
code as: the next patch (formats are gated on the minor version), or the
next minor version when that is the one `scripts/next-release-suites.sh`
ran the parent's cluster suites as; a major release or a skipped version
gets the rule above. Such a commit passes when its parent has a run whose
`full suite` passed (the same code, but for the versions) and one run of
the commit itself has each of these jobs concluded success, not skipped:
`rustfmt`, `clippy`, `script tests`, `benchmark publication paths` (the
version's notes and the versions), `docs site`, `dependency licenses`,
`cargo-deny (advisories, licenses, sources)`, `MSRV` and `examples` (the
lockfiles, the packaged Rust SDK). Pull request and merge queue runs never
count, a job name two jobs share counts as not passed, and a run of the
commit that cannot be read is waited for. A full suite of the commit's own
that fails, is cancelled or is skipped turns this off, and so does a parent whose run was
cancelled by a later merge: the commit's own full suite is waited for
then. Any other change, a single line of code or a hand edit beside the
bump, gets the rule above. The push still runs the commit's full suite;
nothing waits for it.

Refreshing the checked-in scheduler component also changes its binary and
provenance. Such a release is deliberately outside the version-only shortcut:
it waits for its own full suite, including the artifact reproducibility check.
The shortcut is not extended to trust generated binary changes.

A test that needs a component built before, a server or a program passes
without it, and says so to CI: `full suite` fails when a test did all of its
work in no job (`scripts/check-skips.py`). `scripts/skips.txt` holds the
exceptions, each with its reason; macOS and the nightly do not count.

A job's time limit is about twice what the job takes. One that used more than
two thirds of it is named in the summary of `full suite`, with a warning: divide
it, or raise the limit, before a slow runner stops it.

The tests on macOS run nightly and when CI is started by hand. They are
not part of `full suite` and do not gate a release: macOS is no release
target. A red macOS run becomes an issue. They leave out the cluster suite's
copy over mutual TLS (`cluster_over_tls`), which runs on Linux.

The commit of a release pull request (its title, and so its squashed
commit's message, starts with `release: `) is never cancelled by a later
push: its CI run has a concurrency group of its own. Every other push
replaces the run in progress on its branch, so a burst of merges runs the
full suite once, on the latest commit. When a release commit's run fails
on a test that is known to be flaky, re-running its failed jobs once
(with an issue filed for the test) is enough: the gates read each job's
latest attempt.

## Steps

`scripts/release.sh` needs `git`, `gh` (logged in), Python 3.11
or later, `cargo` (for `prepare`), `jq`, `curl`, `sha256sum` and `npm` (for `verify`).
Preparing a branch with the embedded scheduler also needs the pinned Rust target
and `wasm-tools` documented in
[the component build instructions](../crates/wasmkeep-server/components/scheduler/README.md).
`WASM_TOOLS` may point to an isolated installation; no global tool replacement
is needed.
Install cosign 3 on your `PATH` before running `tag`, `verify` or
`scripts/mixed-version.sh`. All three verify the signature on `SHA256SUMS`.
The release script refuses a working tree with
changes, polls GitHub once a minute at most, and stops at the first thing that is not as expected,
printing the error. Run again, each command looks at what is already done
and goes on from there.

1. **Write the release's texts** and merge them: the introduction of
   `docs/changelog/unreleased.md`, which becomes the release text, and the
   points under `## Unreleased` in `CHANGELOG.md`
   ([what to write](#the-changelog)). `publish = true` stays set in
   `crates/wasmkeep-sdk/Cargo.toml`.
2. **Prepare.** `scripts/release.sh prepare X.Y.Z` cuts a branch from
   `origin/main` and bumps the version in `Cargo.toml`, in every
   `Cargo.lock` (`cargo update --workspace` in each workspace: no build),
   in the SDK manifests `scripts/check-versions.py` checks and the other
   copies of the TypeScript and Python SDK versions, in the docs' links and
   commands pinned to the release (links to files at the tag, `go get`,
   the download and image names). It moves the notes of `unreleased.md` to
   `docs/changelog/X.Y.Z.md`, leaves an empty `unreleased.md`, gives the
   version its entry in `CHANGELOG.md` and adds its page to
   `docs/SUMMARY.md`. It refuses, with nothing changed, a release that has
   no notes or no points, and a minor release that `upgrade.rs` names for
   something not built (`STATE_SEALING_RELEASE`). It
   fails if a lockfile changed anywhere but in WasmKeep's own package
   versions (a dependency that drifted is fixed on `main` first), runs
   `scripts/build-scheduler.py refresh` and its input check when the branch
   contains the embedded scheduler, then `scripts/check-versions.py`, commits
   `release: X.Y.Z` and opens the pull
   request titled exactly `release: X.Y.Z`. That title is the convention
   the CI concurrency group and `release.sh tag` rely on: never reuse it
   for another change.
3. **Merge** the release pull request once its checks pass, as any other.
   Its push to `main` runs the full suite.
4. **Tag.** `scripts/release.sh tag X.Y.Z` takes the merge commit of the
   merged pull request `release: X.Y.Z` from `origin/main` (never the local
   `HEAD`), waits for CI to pass on that commit (the rule above: its own
   `full suite`, or for the version bump alone its parent's `full suite`
   and its own light jobs, about ten minutes after the merge), then
   creates two annotated, signed tags on it with `git tag -s`: `vX.Y.Z` ("WasmKeep
   X.Y.Z") and `sdks/go/vX.Y.Z` ("WasmKeep Go SDK X.Y.Z"), with a signing
   key added to your GitHub account. It verifies both and pushes them
   together (`git push --atomic`). For tags already on origin, the tag
   object IDs must match the signed local tags. `release.yml` checks that
   `vX.Y.Z` is an annotated tag on the commit whose signature GitHub verifies, applies
   the CI rule above, builds and signs everything, pushes the image and
   opens a **draft** release. `release.sh` waits for it and verifies
   `SHA256SUMS.sigstore.json` against `SHA256SUMS` with cosign, requiring
   the identity `https://github.com/WasmKeep/wasmkeep/.github/workflows/release.yml@refs/tags/vX.Y.Z`
   and issuer `https://token.actions.githubusercontent.com`. It checks that the
   draft holds every file `SHA256SUMS` lists, each with its digest and its
   Sigstore bundle and nothing else, and publishes the draft as a
   pre-release, which starts `publish.yml`. It prints that run and stops.
   Never move or delete a tag: the module proxy and the registries keep
   what they saw. A tag whose own `release.yml` or `publish.yml` cannot
   pass is left as it is, and the next patch version is released instead.

   When the release commit's full suite fails and a fix has to land after
   it, `scripts/release.sh tag X.Y.Z --at <sha>` tags that later commit
   instead. It accepts only a commit id
   on `origin/main` (or the `--base` branch) that descends from the merge
   commit of `release: X.Y.Z`, whose `Cargo.toml` and every copy of the
   version the bump writes still say X.Y.Z, and whose `full suite`
   passed; everything else is as above. It never moves a tag that is
   already pushed, whichever commit it is on.
5. **Approve the registries.** `publish.yml` first checks the release (the
   two tags are annotated, signed with signatures GitHub verifies and on
   the same commit, the version matches every manifest, the same cosign
   check passes, CI passed under the rule above and the
   `registries` environment is protected), builds every package from that
   commit and asks each registry what it already has. Only then does each
   registry that lacks the version wait for a reviewer. Before approving,
   look at the run: it is `publish.yml`, started by the release, on the
   tag. Approving publishes: a version on a registry stays there for good.
   On npm the run picks the distribution tag itself, and its log and
   summary say which (`scripts/npm-dist-tag.py`): `latest` for a version at
   least as high as every stable one on npm, `release-X.Y` for an older
   line's patch, so that `latest` never moves back, and `next` for a
   pre-release. The npm job asks again just before it publishes, and stops
   if the answer changed meanwhile. crates.io and PyPI have no such tag.
   This approval is a person's deliberate step: `release.sh` never gives
   it.
6. **Check from outside.** `scripts/release.sh verify X.Y.Z` checks that
   an npm dist-tag points at the version, that PyPI has its wheel and
   source archive, that crates.io has `wasmkeep-sdk` at it, that the Go
   module proxy and checksum database have `sdks/go/vX.Y.Z`, that
   `ghcr.io/wasmkeep/wasmkeep:X.Y.Z` exists, and it downloads the x86_64
   tarball, repeats the cosign check and checks the exact archive name and
   SHA-256 before extracting it and running its
   `wasmkeep --version`. https://docs.wasmkeep.dev shows the new version's
   docs once `docs.yml` has run (it builds only from a verified signed
   release tag).
7. **The mixed-version check**, on a workstation, against the previous
   release (see [the mixed-version check](#the-mixed-version-check)). For
   a release that changes how nodes behave in a cluster (the cluster
   protocol, a format in the bucket, or the cluster code), it runs on the
   release commit **before the tag** and must pass: it gates the tag. For
   any other release (SDK, docs, tooling or local fixes alone) it runs
   after the tag. The release's upgrade guide says a rolling upgrade is
   supported only once that check has passed for it; until then it gives
   the stop-everything procedure. A failure after the tag becomes an issue
   for the next patch.

## A patch from a release branch

When `main` already carries the next minor version, a patch is cut on a
release branch instead. So is a release of a chosen commit of `main` that
is not its tip: `release.sh prepare` has no `--at`, and it cuts its branch
from `origin/main`, so the merge queue can land other pull requests under
the release pull request before it merges, and the release commit then
carries them. Cut `release/X.Y.Z` at the chosen commit and follow the
steps below; `release.sh tag --at` only moves the tag to a later commit
of the same branch.

- Cut `release/X.Y` (or `release/X.Y.Z`) from the latest tag of that minor
  version (`git tag -l 'vX.Y.*' --sort=-v:refname | head -1`), never from
  `vX.Y.0` once a patch is out: a patch released from `main` has fixes that no
  release branch holds, and the next patch would lose them. If the branch is
  there already, check that it holds that tag
  (`git merge-base --is-ancestor TAG origin/release/X.Y`), or cut another. Both
  workflows match that name: they accept a `full suite` on `main` or on the
  release branch of the tag's minor version, and no other branch. A push
  to `release/**` runs the full suite, as on `main`.
- Cherry-pick the fixes onto the branch through pull requests, then run
  `scripts/release.sh prepare X.Y.Z --base release/X.Y`, merge its pull
  request, and `scripts/release.sh tag X.Y.Z --base release/X.Y`.
- The tag runs the branch's own copy of the workflows: backport a
  workflow fix to the branch before tagging. A patch of an older line
  than the newest on npm needs a separate npm distribution tag. Check
  that `publish.yml` selects one or npm can refuse the version while
  crates.io and PyPI take it.
- `docs.yml` publishes the patch's docs as the site, since the site shows
  the latest release.
- Right after the tag, forward-port to `main` the pin it adds to
  `scripts/mixed-version.sh`, its page `docs/changelog/X.Y.Z.md`, its line in
  `docs/SUMMARY.md` and its entry in `CHANGELOG.md`, below the versions with a
  higher number. Take what it shipped out of `docs/changelog/unreleased.md`.
  If it is the newest release, `main` also takes its version, as
  `scripts/release_bump.py` writes it, and `ROADMAP.md` and
  `docs/limitations.md` reflect it.

## The changelog

[`CHANGELOG.md`](../CHANGELOG.md) is an index: for each version its date, two
to four short points and a link to its full notes. The full notes are in
`docs/changelog/`, a page for each version, and the same text is the version's
GitHub release. People read them to decide whether to upgrade, on GitHub and on
a phone.

**A pull request writes its entry in `docs/changelog/unreleased.md`,** and
nowhere else, under `Breaking changes`, `Added`, `Changed` or `Fixed`. Two pull
requests that add an entry at the same place conflict: put yours beside a
related one, not always last. Links are relative to that folder.

- **One to three lines per change**, with a link to its pull request, which
  holds the detail: the cause, the measurements, the tests.
- **A security or data-loss fix may be longer.** Its readers must be able to
  tell whether they are affected: which versions, which configuration, what was
  exposed or lost, and what to do after the upgrade.

**Whoever prepares the release writes two texts,** in a pull request before it:

- at the top of `unreleased.md`, three to five lines in plain words: what is
  new, what could break, what to do;
- in `CHANGELOG.md`, under `## Unreleased`, the points: what a user gains, in
  plain words and one short sentence each. What breaks comes first and starts
  with `**Breaking:**`. One point is enough for a small patch, and more than
  four are refused. They hold no link, and say nothing that the notes do not
  say. With `## Unreleased (X.Y.Z)`, only that version can be prepared.

`prepare` does the rest. It cuts notes over 14,000 bytes into several pages
(`PAGE_LIMIT` in `scripts/release_bump.py`), before a `### ` heading if it can;
the first page lists the others and repeats the points on what breaks. The 20
latest versions keep their points; an older one keeps one line, made of its
first breaking change and its first other point.

`scripts/check.sh` prints a warning, never a failure, when a page passes
14,000 bytes, or `unreleased.md` 8,000: a longer page may not open in the GitHub
mobile app. Released notes stay as they are. Do not add a minor-version index page (`X.Y.md`).

## The mixed-version check

It runs against the previous release, on a workstation,
alone (nothing heavy beside it: it times node starts and deliveries), and
never in CI or in `check.sh`. It gates the tag of a release that changes
how nodes behave in a cluster (step 7 above), and it decides what the
release's upgrade guide may say (below):

```bash
# Before the version bump
MIXED_VERSION_NEW_VERSION=0.29.0 ./scripts/mixed-version.sh v0.28.0
# Once the checkout reports 0.29.0
./scripts/mixed-version.sh v0.28.0
```

The checkout must report a different version from the old release. Each
release adds its SHA-256, from its signed `SHA256SUMS`, to the script, and
becomes the default.

What becomes of an app that is older than that is a drill of its own, a few minutes long:
`./scripts/drills/old-app.sh` makes an app and a backup with each of its pinned starting releases. It then
checks that this checkout refuses the app without a write and restores the backup. The drill starts and
finalizes the original app on the latest pinned patch of each intervening minor version. It checks that
this checkout then serves the original writes. It runs nightly. Run it before tagging a release that
removes a reader or moves the oldest floor.

Use a release pinned in the script. It runs in one of two modes, by
the minor versions of the old release and of the checkout's build, and
says which on its first line and in the report:

- **The next minor version**: the phases below that apply to this pair. It is the proof of
  [ADR 0043, section 8](adr/0043-rolling-upgrades.md#8-how-the-mixed-version-check-becomes-the-proof),
  and the old release must be the last of its minor version. A new side
  two minor versions ahead is refused (exit 2): nodes serve beside each other
  one minor version apart.
- **The same minor version** (a patch): the upgrade
  under load, one node back and up again, the four paths at the end of
  this section and both CLIs on the mixed cluster. Nothing is gated
  between two patches, so the gate, the returning old node, the tracing
  phase, the old CLI on a finalized cluster and the side app are left
  out.

A cluster whose nodes are all stopped may skip minor versions. That is a check of its own, fifteen to
twenty-five minutes for each run. All three run before the tag of a minor version:

```bash
MIXED_VERSION_ONLY=stopped MIXED_VERSION_NEW_VERSION=0.29.0 ./scripts/mixed-version.sh v0.27.0
MIXED_VERSION_ONLY=stopped MIXED_VERSION_NEW_VERSION=0.29.0 ./scripts/mixed-version.sh v0.19.1
MIXED_VERSION_ONLY=stopped MIXED_VERSION_NEW_VERSION=0.29.0 MIXED_VERSION_THROUGH=v0.28.0 \
  ./scripts/mixed-version.sh v0.27.0
```

Once the checkout reports 0.29.0, omit `MIXED_VERSION_NEW_VERSION`.
The third run uses a pinned intermediate release without finalizing it.
It must be newer than the starting release and older than the destination.

Each writes every kind of state with the old release, stops every node, starts this checkout over the floor as
it was left, and reads everything back after each start:

- the acknowledged writes of the ledger, each once: through each node, and from the bucket alone;
- counters, files, secrets and the configuration: through each node;
- the messages of a room: by a client on each node;
- alarms, each run once, and deleted actors: through one node.

The old release must then refuse to start and change nothing, since this checkout raised the floor. The first and
the third run go back to the minor version before this checkout, then on to this checkout, before the finalize. The first also starts an old and a
new node together, in each order of their writes that matters. The second kills the old nodes instead of
stopping them.

It starts three nodes of the old release (downloaded with `gh` and checked
against its `SHA256SUMS` and a SHA-256 pinned in the script) on a local
moto bucket, deploys a test app with rooms and their pushers, and moves
one node at a time to the binary built from the checkout (drain, stop,
swap, start, undrain). A version without a pinned SHA-256 is refused
unless `OLD_SHA256` gives it. Each run verifies the signed manifest with
cosign 3 as in step 4, checks the cached archive, extracts it afresh and
checks the binary's version. For the old guest sources, point
`MIXED_VERSION_OLD_SRC` at a new path outside the checkout or at a cache
the script completed for that release. An existing directory without
`.complete` is refused. Each build sets its own target directory regardless
of `CARGO_TARGET_DIR`.

After each step it checks durable writes, `actors.call` between every pair
of nodes, alarms, secrets, env files, WebSocket room delivery, and
`cluster status` from both versions' CLIs. While the cluster is mixed, both
CLIs run `deploy`, `secrets set`, `cluster drain` and `backup create`. Then,
for the next minor version, every phase counting in the exit status:

- **Writes held by a peer.** Before the rest, and between two patches too, on three
  nodes of its own ([`peer-held.py`](../scripts/mixed-version/peer-held.py)): a
  `peer-held` class is written to without a pause while each node is drained,
  stopped and replaced. An old owner, then a new one, is killed while writes that it
  acknowledged are on a witness alone, of either version, and a node of the other
  version takes over from it. Every acknowledged write must be there once, on each node
  and in the bucket. Then one tail is given up for good, and the check must miss
  exactly those writes. `MIXED_VERSION_ONLY=peer-held` runs this phase alone, in
  about five minutes; that is no pass of the check.
- **Back and forward.** One node returns to the old release and goes up
  again, with the same checks, before anything is finalized.
- **The gate**, on each format or key that the new minor version brings, if
  it brings one: refused while a node of the old release is live, naming
  it, and so is `cluster upgrade finalize`; with every node new, still
  refused, naming the floor; accepted after `cluster upgrade finalize`. The
  head of the script lists what it checks for each new minor version, and
  what else changes at that finalize.
- **The returning old node.** After the finalize, a node of the old
  release is started: it stops itself on the app's upgrade floor, which it
  names in its log, answers no request and writes no lease, and the counter
  goes on through the others.
- **Tracing.** Two new nodes export to a collector the script runs
  (`scripts/mixed-version/otlp-sink.mjs`), with `--trace-sample 0`. A
  client's sampled `traceparent` forwarded by the node of the old release
  is not followed and nothing is exported for it; through a new node with
  `--trace-trust-incoming` it is followed on both nodes; and the old
  node's guest receives a tracing node's header as any other
  ([ADR 0044, section 4](adr/0044-traces.md#4-sampling)).
- **The old CLI on the finalized cluster.** `cluster status`, `secrets
  set`, `cluster drain`, `backup create` and `deploy`: each works, and what
  it wrote is read by the new nodes, or it is refused with the message it
  is known by and changes nothing. After the old CLI's `backup create`, the
  archives hold every run they held, and the new CLI adds one after it.
- **The skew check, with a started node**
  ([ADR 0043, section 5](adr/0043-rolling-upgrades.md#5-the-skew-check)).
  A fourth node, of the new side, is started into a side app beside a
  live heartbeat written for it two minor versions below: it must never
  be ready, name that node in its log and write no lease.
- **The finalize with no live node** (ADR 0043, "Not settled" 10). The
  side app's only node is stopped cleanly on the old release: `cluster
  upgrade finalize` is refused, naming it. Stopped on the new version, it
  is accepted, and a node of the old release started into the app then
  stops on its floor. The node's lease is removed with `cluster forget`.

**The new side's version.** Only a `wasmkeep` of the next minor version
writes a gated format or finalizes, and a build of the checkout reports
the workspace version, which is bumped in the release's pull request. The
run after a tag is the plain one, on a checkout of the tag: the script
uses the release build and overrides nothing.

Before the bump, the next-minor phases can still be run:

```bash
MIXED_VERSION_NEW_VERSION=0.29.0 ./scripts/mixed-version.sh v0.28.0
```

That builds the new side with the cargo feature `test-version` of
`wasmkeep-cluster` and `WASMKEEP_TEST_VERSION` in the build's environment,
read by its `build.rs` alone. The binary reports `0.29.0+test.<commit>`,
warns at every `serve`, and is built into `target/mixed-version/build`,
never `target/release`. No release build sets the feature, without it the
variable is ignored, and nothing changes the version of a built binary;
`release.yml` stops if the binary or the image it built reports `+test`,
or on a tag anything but the tag's version. Without the variable, a
checkout whose version still has the old release's minor version runs the
same-minor mode.

The same feature runs the cluster suites, and the unit tests of the cluster,
server and CLI crates, as the next minor release before
the bump: `./scripts/next-release-suites.sh` (CI's "cluster suites as the
next release" jobs, and without the TLS copy in `./scripts/check.sh --full`).
Its nodes create a fresh app's upgrade floor at the next minor version, so every
format the release turns on is in force there, as it will be on the
release's pull request. A test that fails only there blocks the release:
fix it on `main` first.

The commit of a minor release is the first whose version is ahead of every
registry, and the first whose next release is the version after it. The
nightly runs both before: the suites with `NEXT_RELEASE_VERSION=after-next`
(`nightly.yml`), and the projects that `wasmkeep new` writes at the next
version (CI's schedule, `release_bump.py try-next`). Look at the last nightly
before you prepare a minor release.

Four paths of the upgrade have checks of their own, each failing when it
could not be brought about:

- **The start floor.** No client sees a failure from a node's start. The
  calls the started node refuses as signed before its start are counted. On
  one machine's clock, peers rarely call a node within its first second, so
  the report notes when there were none.
- **The stored idle position.** Once a room and its pusher have both left
  memory, the first publish reaches every client with no history fetch.
  This is checked with the checkout's pusher, on a room built with the old
  SDK and then on one built with the new SDK.
- **Kept apart.** A pusher woken on its room's node is sent on to a peer.
  A placed wake-up refused as apart is read and run by a node of the other
  version, in both directions.
- **A drain with the room.** A node of the checkout holding the room is
  drained with clients connected, and every client still holds every
  acknowledged number.

It writes `target/mixed-version/report.txt`, ending with a table of
passes, failures and seconds for each step. It exits with 1 if any check
failed, in any phase. The same run as an ignored test:
`WASMKEEP_MIXED_VERSION=1 cargo nextest run -p wasmkeep-cli --test
mixed_version --run-ignored only --no-capture`.

A minor release rewrites the first section of
[Upgrading WasmKeep](cluster-upgrades.md) for its own pair of versions, in
place of the pair before. It says "one node at a time" once the check has
passed for that pair (before the tag, or after it for a release that changes
nothing in the cluster), and "stop every node" otherwise. After a release, add its SHA-256
to `PINNED_SHA256` at the top of the script and make it the default
`OLD_VERSION`.

## If a run stops half-way

- **A registry refused, or an approval was rejected or ran out**: use
  "Re-run failed jobs" on the run, or run the workflow by hand on the tag
  (Run workflow, with the tag as the ref). It publishes the same files.
- **The image was tagged, but not signed** (`cosign` failed, or the job
  was cancelled): use "Re-run failed jobs" within a day, while the run's
  image digests are kept. The version's tag already holds exactly those
  images, so the job signs and verifies it
  (`scripts/image-index.sh`). A new run builds the images again, with
  other digests, and is refused: a version's image is never replaced. Past
  the day, delete the unsigned tag by hand if it was never released, and
  run the workflow again.
- **Running `release.yml` by hand** (a dry run, or again on a tag) works
  from a `v<version>` tag or from `main` only: the workflow signs and pushes
  images with its own identity, so it refuses any other ref. The signed
  files also get a GitHub build provenance attestation:
  `gh attestation verify <file> --repo WasmKeep/wasmkeep`.
- **`publish.yml` itself is wrong at the tag**: it cannot be fixed for
  that tag, since a run always uses the tag's own copy. Publish what is
  missing by hand from a checkout of the tag (`cargo publish`,
  `npm publish --tag <tag>`, `twine upload`), and fix the workflow for the
  next release. The npm tag is what
  `python3 scripts/npm-dist-tag.py <version> <packument>` prints, with
  the registry's document for the package
  (`curl -o packument.json https://registry.npmjs.org/@wasmkeep%2fsdk`).

Either way a registry that has the version starts no job and asks for no
approval, and PyPI is asked file by file, so a release that got its wheel
but not its source archive gets the missing one. Nothing is retried in a
loop: a registry that refused keeps its error in the job's log.

## Set up once

The registries trust this repository's `publish.yml` by its file name and
its environment, with no stored token ("trusted publishing"). They do not
check the branch or the tag: a copy of the file on any branch has the same
identity. The `registries` environment is therefore the boundary, and its
settings matter.

- **GitHub, the `registries` environment**: required reviewers;
  deployment limited to the tags `v*`; administrators not allowed to
  bypass it; "prevent self-review"
  once there is more than one maintainer. `publish.yml` refuses to run if
  the environment is missing, has no reviewers or accepts any ref.
- **GitHub, the tags**: the ruleset that keeps `v*` and `sdks/go/v*` from
  being moved or deleted. With several maintainers, also restrict who may
  create them.
- **GitHub, the release branches**: a ruleset on `release/**` that forbids
  deleting and force-pushing them. A patch's tag is accepted on such a
  branch, so it needs the same care as `main`.
- **The names.** A registry can trust a workflow only for a package that
  exists, except PyPI. Reserve the crate and the npm package once, by
  hand, with a `0.0.0` placeholder that says so in its
  description: `cargo publish` of a crate named `wasmkeep-sdk`, and
  `npm publish` of `@wasmkeep/sdk`. Reserve the unscoped npm name
  `wasmkeep-ts` the same way, as a placeholder that points to
  `@wasmkeep/sdk`: it is the name of the SDK's build command, and `npx`
  looks a command up as a package when it is not installed. Every real version then goes out
  through `publish.yml`, with a provenance statement.
- **crates.io**: in the crate's settings, a trusted publisher: owner
  `WasmKeep`, repository `wasmkeep`, workflow `publish.yml`, environment
  `registries`.
- **npm**: in the package's settings, a trusted publisher with the same
  values, **with `npm publish` allowed** (a new one allows only staged
  publishes otherwise). npm removes a trusted publisher that has not
  published within two days of being created: create it during step 1 of
  the first release, not earlier. The fields are case-sensitive, and
  `repository.url` in `package.json` must be this repository.
- **PyPI**: a *pending publisher* for the project `wasmkeep` with the
  same four values. The first run creates the project. A pending publisher
  does not reserve the name: make the first release soon after.

`publish.yml` keeps its file name and its jobs stay in it: a renamed or
reusable workflow would be refused by the registries.

## Pinned tools

Nothing a release builds with is fetched unchecked: `rustup-init`
(`scripts/build-portable.sh`), TinyGo, LDC and the WASI adapter
(`scripts/componentize-core.sh`) are pinned by version and SHA-256, and the
Python tools CI and the workflows install come from
`scripts/requirements/*.txt`, installed with `--require-hashes`. The Python
SDK's build backend is among them: the wheel is built with
`python -m build --no-isolation` against the hatchling `packaging.txt` locks,
so the build resolves nothing from the index. To move a
Python pin, edit the `.in` beside it and run
`uv pip compile --universal --generate-hashes --python-version 3.12 --no-header X.in -o X.txt`.
