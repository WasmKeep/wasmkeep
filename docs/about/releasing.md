# How we release

For maintainers. A release is a signed tag on a commit of `main`, or of a
release branch for a patch, that passed CI. `scripts/release.sh` runs the steps,
two workflows build and publish, and a person approves each step that cannot be
undone. Nobody starts a CI run by hand.

```bash
scripts/release.sh prepare X.Y.Z    # opens the pull request
scripts/release.sh tag X.Y.Z        # after its merge
scripts/release.sh verify X.Y.Z     # after the registries are approved
```

If a command stops, it prints the error. Correct the cause and run it again: it
goes on from what is already done. For a stopped workflow, see [If a run stops
half-way](#if-a-run-stops-half-way).

## Before you start

- **Tools:** `git`, `gh` (logged in), Python 3.11 or later, `jq`, `curl`,
  `sha256sum`, `npm` for `verify`, `cargo` for `prepare`, and **cosign 3** for
  `tag`, `verify` and `scripts/mixed-version.sh`.
- `prepare` also needs the pinned Rust target and `wasm-tools` of [the scheduler
  component](../../crates/wasmkeep-server/components/scheduler/README.md).
  `WASM_TOOLS` can name a separate copy.
- `verify` and the mixed-version check run on Linux x86_64 only. The check also
  needs `cargo` with `wasm32-wasip2`, Node 22 or later, and `uv` or
  `moto_server`.
- A working tree without changes.
- For a minor release, **look at the last nightly**. It runs the cluster suites
  as the version after the next (`NEXT_RELEASE_VERSION=after-next`), and the
  projects of `wasmkeep new` at the next version.

## Steps

### 1. Write the texts

In a pull request, before the release: the introduction of
`docs/changelog/unreleased.md`, and under `## Unreleased` in `CHANGELOG.md` the
points, with one or two sentences above them for a new minor version ([what to
write](#the-changelog)). Merge it. Leave
`publish = true` in `crates/wasmkeep-sdk/Cargo.toml`.

### 2. Prepare

`scripts/release.sh prepare X.Y.Z` cuts a branch from `origin/main` and:

- writes the version in `Cargo.toml`, every `Cargo.lock`, the SDK manifests and
  the links and commands in the docs that name the release;
- writes the points and the notes at the top of `docs/changelog/X.Y.md`, and the
  points in `CHANGELOG.md`. A new minor version gets its page and its line in
  `docs/SUMMARY.md`;
- rebuilds the embedded scheduler, and runs `scripts/check-versions.py`;
- commits `release: X.Y.Z` and opens the pull request of that title.

**Never use that title for another change.** CI and `release.sh tag` go by it.

It refuses, and changes nothing, if the release has no notes or no points, if a
new minor version has no introduction in `CHANGELOG.md`, or if
`upgrade.rs` names this minor release for something that is not built
(`STATE_SEALING_RELEASE`). It fails if a lockfile changed in anything but
WasmKeep's own versions: correct that on `main` first.

### 3. Merge

Merge the pull request once its checks pass. The push to `main` runs the full
suite.

### 4. Run the checks that come before the tag

| Check | When |
| --- | --- |
| [The mixed-version check](#the-mixed-version-check), on the release commit | The release changes how nodes behave in a cluster: the protocol, a format in the bucket, or the cluster code |
| [The four runs with stopped nodes](#an-upgrade-with-every-node-stopped) | Every minor release |
| `./scripts/drills/old-app.sh` | The release removes a reader or moves the oldest floor |

They must pass. For any other release (SDK, docs, tools, local fixes), run the
mixed-version check after the tag. A failure then becomes an issue for the next
patch.

### 5. Tag

`scripts/release.sh tag X.Y.Z`:

1. takes the merge commit from `origin/main`, never your local `HEAD`;
2. waits for [CI to pass](#what-ci-must-pass) on it. For the version bump alone
   that is about ten minutes;
3. makes two signed tags, `vX.Y.Z` and `sdks/go/vX.Y.Z`, verifies them and
   pushes them together. The signing key must be in your GitHub account;
4. waits for `release.yml`, which builds and signs everything, pushes the images
   and opens a **draft**;
5. checks the signature of `SHA256SUMS` with cosign, and that the draft has
   every file with its digest and nothing else;
6. publishes the draft, as "Latest" if no higher version is out. That starts `publish.yml`. It prints
   that run and stops.

**Never move or delete a tag.** The Go proxy and the registries keep what they
saw. If a tag's own workflows cannot pass, leave it, and release the next patch
version.

**If the full suite of the release commit fails and a fix must land after it:**
`scripts/release.sh tag X.Y.Z --at <sha>`. That commit must be on `origin/main`
(or the `--base` branch), after the merge commit, still say X.Y.Z everywhere,
and have a `full suite` that passed. It never moves a tag that is already
pushed.

### 6. Approve the registries

**A version on a registry stays there for good.** `release.sh` never approves.

`publish.yml` first checks the tags, the signatures, the versions, CI and the
settings of the `registries` environment. It builds each package, and asks for
approval for each registry that lacks the version. Look at the run before you
approve: it must be `publish.yml`, started by the release, on the tag.

npm's tag is chosen by `scripts/npm-dist-tag.py`, and the log says which:
`latest` for the highest stable version, `release-X.Y` for a patch of an older
line, `next` for a pre-release.

### 7. Check from outside

`scripts/release.sh verify X.Y.Z` checks npm, PyPI, crates.io, the Go proxy and
checksum database, and the image. It downloads the x86_64 archive, checks its
signature and SHA-256, and runs `wasmkeep --version`. https://docs.wasmkeep.dev
shows the new version once `docs.yml` has run.

### 8. After the release

- Add its SHA-256, from its signed `SHA256SUMS`, to `PINNED_SHA256` in
  `scripts/mixed-version.sh`, and make it the default `OLD_VERSION`.
- Run the mixed-version check, if it did not gate the tag.
- For a minor release, the first section of [Upgrading
  WasmKeep](../operate/upgrading.md) describes its own pair of versions. It says
  "one node at a time" **only if the check has passed for that pair**, and "stop
  every node" otherwise.

## What a release has

One version for all of it: the workspace version in `Cargo.toml`.

| Part | Where | Made by |
| --- | --- | --- |
| Seven files: the Linux binaries (x86_64, aarch64; each with its SBOM), the components, the C and Zig SDKs, `SHA256SUMS` and its Sigstore bundle | The GitHub release | `release.yml`, on the tag |
| The image and the [toolchain image](../deploy/toolchain.md), amd64 and arm64, signed | `ghcr.io/wasmkeep/wasmkeep:<version>`, `ghcr.io/wasmkeep/toolchain:<version>` | `release.yml` |
| The Rust, TypeScript and Python SDKs | crates.io `wasmkeep-sdk`, npm `@wasmkeep/sdk`, PyPI `wasmkeep` | `publish.yml`, when the release is published |
| The Go SDK | This repository, tag `sdks/go/v<version>` | You, with the release's tag |
| The docs | https://docs.wasmkeep.dev | `docs.yml`, when the release is published |

## What CI must pass

`release.yml`, `publish.yml` and `release.sh tag` use one rule,
`scripts/ci-gate.sh`:

> Among the CI runs for the tagged commit, on `main` or on the release branch of
> its minor version, one has a job `full suite` that passed.

They wait while such a run is queued or in progress, and fail otherwise. A run
on another branch or a pull request does not count.

**`full suite`** passes when every one of its jobs passed: the tests on x86_64
and arm64, the cluster suites as the next minor release, the simulations, the
advisories, every language, S3 and PostgreSQL. A skipped job counts against it.
So does a test that did its work in no job (`scripts/check-skips.py`;
exceptions, with reasons, are in `scripts/skips.txt`). macOS runs nightly and
gates nothing.

**The version bump alone** does not wait for a second full suite.
`scripts/release_bump.py release-only` decides: one parent, and exactly the
changes that the bump writes, to the next patch or to the minor version that CI
already tested. It passes if:

- the parent's `full suite` passed;
- one run of the commit itself passed each of these: `rustfmt`, `clippy`,
  `script tests`, `benchmark publication paths`, `docs site`,
  `dependency licenses`, `cargo-deny (advisories, licenses, sources)`, `MSRV`
  and `examples`.

Any other change waits for its own full suite: a line of code, a rebuilt
scheduler, a major or skipped version. So does a bump whose own full suite
failed, or whose parent's run was cancelled.

**Good to know**

- The CI run of a commit named `release: ...` is never cancelled by a later
  push. Other runs are.
- If a test known to be flaky fails, file an issue and re-run the failed jobs
  **once**. The gates read the latest attempt.
- A job that uses more than two thirds of its time limit is named in the summary
  of `full suite`. Divide it, or raise the limit.

## A patch from a release branch

Use this when `main` already has the next minor version, or to release a commit
of `main` that is not its tip. `prepare` always cuts from the tip.

1. **Cut `release/X.Y`** (or `release/X.Y.Z`) from the **latest tag** of that
   minor version, or from the chosen commit:

   ```bash
   git tag -l 'vX.Y.*' --sort=-v:refname | head -1
   git merge-base --is-ancestor TAG origin/release/X.Y   # if the branch is there already
   ```

   Never cut from `vX.Y.0` once a patch is out: the next patch would lose its
   fixes.
2. **Cherry-pick the fixes** through pull requests. Also backport any workflow
   fix: the tag runs the branch's own copy of the workflows. For a line older
   than the newest on npm, check that its `publish.yml` chooses a separate npm
   tag. Otherwise npm can refuse the version while crates.io and PyPI take it.
3. **Prepare, merge, tag:**
   `scripts/release.sh prepare X.Y.Z --base release/X.Y`, then
   `scripts/release.sh tag X.Y.Z --base release/X.Y`. The site then shows this
   patch's docs.
4. **Right after the tag, bring to `main`:** its pin in
   `scripts/mixed-version.sh`, its part of `docs/changelog/X.Y.md`, and its
   points in `CHANGELOG.md`, or its date if `X.Y` is in the table there.
   Take what it shipped out of `unreleased.md`. If it is the newest release,
   `main` also takes its version (`scripts/release_bump.py`), and `ROADMAP.md`
   and `docs/reference/limitations.md` say so.

## The changelog

The full notes are in `docs/changelog/`, one page for each minor version, with
all its patches, newest first: `docs/changelog/0.17.md` has every 0.17.x. Each
version has its points, a line `**Full notes**`, then its notes. Those notes
alone are the text of the GitHub release. [`CHANGELOG.md`](../../CHANGELOG.md) is
the index: the points of the newest three minor versions, and a table of the
older ones. People read them to decide whether to upgrade, often on a phone.

**Every pull request writes its entry in `docs/changelog/unreleased.md`**, and
nowhere else, under `Breaking changes`, `Added`, `Changed` or `Fixed`.

- **One to three lines for each change**, with a link to the pull request, which
  has the detail.
- **A security or data-loss fix can be longer.** Say which versions and settings
  are affected, what was exposed or lost, and what to do after the upgrade.
- Put it beside a related entry, not always last: that avoids conflicts. Links
  are relative to that folder.

**Whoever prepares the release writes two texts:**

- at the top of `unreleased.md`, three to five lines: what is new, what could
  break, what to do;
- in `CHANGELOG.md`, under `## Unreleased`, one to four points of one short
  sentence: what a user gains. What breaks comes first, with `**Breaking:**`. No
  links, and nothing that the notes do not say. `## Unreleased (X.Y.Z)` allows
  only that version to be prepared.

**For a new minor version, also write its introduction:** one or two sentences
above those points, in plain words, on what it brings. It goes to the top of the
minor version's page, and later into the table. A patch has none.

```markdown
## Unreleased

What this minor version brings, in one or two sentences.

- **Breaking:** what breaks, and what to do.
- What a user gains.

[Full notes](docs/changelog/unreleased.md)
```

`prepare` does the rest. The fourth minor version from the top becomes a row of
the table. `scripts/check.sh` warns, and never fails, when `CHANGELOG.md` is over
14,000 bytes or `unreleased.md` over 8,000. Released notes stay as they are.

## The mixed-version check

It upgrades a small cluster from the previous release to this checkout, one node
at a time, under load. Run it on a workstation with nothing heavy beside it: it
measures times. It never runs in CI.

```bash
# Before the version bump
MIXED_VERSION_NEW_VERSION=0.34.0 ./scripts/mixed-version.sh v0.33.0
# Once the checkout reports 0.34.0
./scripts/mixed-version.sh v0.33.0
```

It exits 1 if any check failed, and writes `target/mixed-version/report.txt`,
with a table of passes, failures and times.

- The old release must be pinned in the script, or give its hash in
  `OLD_SHA256`. It must be the last of its minor version, and one minor version
  behind at most.
- `MIXED_VERSION_NEW_VERSION` makes a test build that reports
  `0.34.0+test.<commit>`. It is never released: `release.yml` stops if a binary
  or image says `+test`.
- For the old release's guest sources, `MIXED_VERSION_OLD_SRC` names a new
  directory outside the checkout, or one that the script completed earlier.
- As a test:
  `WASMKEEP_MIXED_VERSION=1 cargo nextest run -p wasmkeep-cli --test mixed_version --run-ignored only --no-capture`.

**What it checks**

| Phase | Next minor version | Patch |
| --- | --- | --- |
| Durable writes, calls between nodes, alarms, secrets, rooms and both CLIs, after each step | Yes | Yes |
| Writes held by a peer, with nodes killed. `MIXED_VERSION_ONLY=peer-held` runs it alone, in five minutes; **that is no pass** | Yes | Yes |
| Gated writes. Kill an old and a new owner with answers held. `MIXED_VERSION_ONLY=gated` alone is **no pass** | Yes | Yes |
| One node goes back to the old release, and up again | Yes | Yes |
| A node's start, a room's stored position, a pusher kept apart, a drain with a room | Yes | Yes |
| New formats are refused before `cluster upgrade finalize`, and accepted after | Yes | No |
| An old node after the finalize stops itself, and writes nothing | Yes | No |
| The old CLI on the finalized cluster works, or is refused and changes nothing | Yes | No |
| Tracing across versions | Yes | No |
| A node two minor versions ahead never becomes ready | Yes | No |
| The finalize with no live node | Yes | No |

The head of `scripts/mixed-version.sh` lists each check, and [ADR 0043, section
8](../adr/0043-rolling-upgrades.md#8-how-the-mixed-version-check-becomes-the-proof)
says what it proves.

**The suites as the next minor release.** `./scripts/next-release-suites.sh`
runs the cluster suites and the unit tests of the cluster, server and CLI crates
with every new format on. CI runs it too. A test that fails only there **blocks
the release**: correct it on `main` first.

### An upgrade with every node stopped

A stopped cluster may skip minor versions. **All four runs must pass before a
minor release.** The first, 0.33 to 0.34, starts with a gated class and runs
0.33 again before finalizing.

```bash
MIXED_VERSION_ONLY=stopped MIXED_VERSION_NEW_VERSION=0.34.0 ./scripts/mixed-version.sh v0.33.0
MIXED_VERSION_ONLY=stopped MIXED_VERSION_NEW_VERSION=0.34.0 ./scripts/mixed-version.sh v0.32.1
MIXED_VERSION_ONLY=stopped MIXED_VERSION_NEW_VERSION=0.34.0 ./scripts/mixed-version.sh v0.19.1
MIXED_VERSION_ONLY=stopped MIXED_VERSION_NEW_VERSION=0.34.0 MIXED_VERSION_THROUGH=v0.33.0 \
  ./scripts/mixed-version.sh v0.32.1
```

Once the checkout reports 0.34.0, leave out `MIXED_VERSION_NEW_VERSION`.
`MIXED_VERSION_THROUGH` is a pinned release between the two.

Each run writes every kind of state with the old release, stops the nodes,
starts this checkout, and reads everything back. A release two or more minor
versions behind must then refuse to start.

### An app older than that

`./scripts/drills/old-app.sh` makes an app and a backup with each of its pinned
old releases. This checkout must refuse the app without a write, restore the
backup, and serve the app once it went through each minor version between. It
takes a few minutes, and also runs nightly.

## If a run stops half-way

| What happened | What to do |
| --- | --- |
| A registry refused, or an approval was rejected or expired | "Re-run failed jobs", or run the workflow by hand on the tag. It publishes the same files |
| The image is tagged but not signed | "Re-run failed jobs" **within a day**. A new run builds other images and is refused: an image is never replaced. After a day, delete the unsigned tag by hand, only if it was never released, and run the workflow again |
| `release.yml` must run again by hand | From the `v<version>` tag, or from `main` for a dry run. Any other ref is refused |
| `publish.yml` is wrong at the tag | It cannot be corrected for that tag. Publish what is missing by hand from a checkout of the tag, then fix the workflow for the next release |

By hand: `cargo publish`, `npm publish --tag <tag>`, `twine upload`. For the npm
tag:

```bash
curl -o packument.json https://registry.npmjs.org/@wasmkeep%2fsdk
python3 scripts/npm-dist-tag.py <version> packument.json
```

A registry that already has the version is skipped. PyPI is asked file by file.
A refusal is in the job's log.

Every signed file also has a build attestation:
`gh attestation verify <file> --repo WasmKeep/wasmkeep`.

## Set up once

The registries trust `publish.yml` by its **file name** and its **environment**,
without a stored token. They do not check the branch or tag. So the `registries`
environment is what protects them. Do not rename the file, or move its jobs to
another workflow.

**GitHub**

- The `registries` environment: required reviewers, tags `v*` only, no bypass
  for administrators, and "prevent self-review" once there are two maintainers.
  `publish.yml` refuses to run without reviewers, or if any ref is accepted.
- A ruleset that forbids moving or deleting `v*` and `sdks/go/v*`. With several
  maintainers, also limit who creates them.
- A ruleset that forbids deleting or force-pushing `release/**`.

**Registries.** The trusted publisher is always: owner `WasmKeep`, repository
`wasmkeep`, workflow `publish.yml`, environment `registries`.

- **crates.io:** first publish a `0.0.0` placeholder named `wasmkeep-sdk` by
  hand. Then add the publisher.
- **npm:** the same with `@wasmkeep/sdk`, and with `wasmkeep-ts`, which points
  to it: `npx` looks for that name. Add the publisher **with `npm publish`
  allowed**. npm removes one that has not published within two days, so add it
  during step 1 of the first release. Names are case-sensitive, and
  `repository.url` in `package.json` must be this repository.
- **PyPI:** add a *pending publisher* for `wasmkeep`. It does not reserve the
  name: release soon after.

## Pinned tools

Everything that a release builds with is pinned by version and hash:
`rustup-init` (`scripts/build-portable.sh`), TinyGo, LDC and the WASI adapter
(`scripts/componentize-core.sh`), and the Python tools
(`scripts/requirements/*.txt`, installed with `--require-hashes`). The Python
wheel is built with `python -m build --no-isolation`, so it fetches nothing.

To move a Python pin, edit the `.in` file beside it, then:

```bash
uv pip compile --universal --generate-hashes --python-version 3.12 --no-header X.in -o X.txt
```
