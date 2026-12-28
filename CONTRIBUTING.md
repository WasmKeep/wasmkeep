# Contributing to WasmKeep

Thanks for your interest. WasmKeep is alpha; the design is described in
[docs/overview.md](docs/overview.md), [docs/concepts.md](docs/concepts.md),
[docs/cluster.md](docs/cluster.md) and the ADRs ([docs/adr](docs/adr)), and
the roadmap is in [ROADMAP.md](ROADMAP.md). Read the ADRs that touch your
change before proposing anything non-trivial.

## Building and testing

Use the Rust toolchain in `rust-toolchain.toml`. Run `./scripts/doctor.sh`
to check local prerequisites; it reports missing tools without installing them.
Tests use nextest's process isolation; do not fall back to `cargo test`.
The separate madsim suite deliberately uses `cargo test` with its own configuration.

Rust integration tests also build TypeScript guests. Install Node.js and run
`npm ci --prefix sdks/typescript` in a fresh checkout before running them.
The Rust test route checks these prerequisites before compiling; it exercises
esbuild and resolves the component builder without building a guest or installing
anything. `./scripts/doctor.sh --rust-tests` runs that check explicitly;
`--rust` checks only the Rust tools. `CHECK_SKIP_LANGS=1` skips the separate
language matrix, so it does not remove this integration-test prerequisite.

Run `./scripts/check.sh` before committing:

- Documentation only: publication paths and light local link checks, without mdBook.
- Rust: formatting, Clippy and changed crates' tests plus their dependents.
- Lease, replication or simulation changes: the deterministic simulation suite too.
- Scripts: script tests and shell syntax checks; benchmark shell changes run preflight tests.
- A guest SDK (`sdks/typescript`, `sdks/python`, `sdks/go`, `sdks/c`,
  `sdks/d`, `sdks/moonbit`): its own unit tests (`npm test`,
  `sdks/python/test/run.sh`, `go vet` and `go test`, `sdks/c/test/run.sh`
  with the host's C compiler and `sdks/c/test/run-http.sh`, and the D and
  MoonBit body tests, `sdks/d/test/run.sh` and `sdks/moonbit/test/run.sh`,
  under Node against `sdks/test/fake-http.mjs`), plus the Rust suite, since
  the examples build on it. A missing toolchain (no `go`, no `wit-bindgen`,
  no MoonBit core bundled, or no `node_modules` until `npm ci`) is skipped
  with a note. The Blood and Goose SDKs (`sdks/blood`, `sdks/goose`) are
  tested by the nightly only; their READMEs say how to run those tests. The Zig SDK (`sdks/zig`) wraps the C SDK;
  `sdks/zig/test/run.sh` runs its clients over the C SDK natively (with
  Zig 0.17, on a change to either).

A test that needs a guest of this repository asks for it with
`guests::build_guest` or `prebuilt::guest` (both in
`crates/wasmkeep-server/tests/support/`), with its folder and its name written
out: CI then builds it before the tests (`scripts/test-guests.py` finds the
calls), and not inside the test's time limit.

A test that needs what may not be there (a component that it does not build, a
server, a program) asks for it with `skips::built`, `skips::var` or
`skips::need` (`crates/wasmkeep-server/tests/support/skips.rs`) and returns
without it. nextest hides what a passed test prints, so a test that prints
"skipped" and returns looks like any other: CI finds one that no job ever ran
with those calls (`scripts/check-skips.py`, exceptions in `scripts/skips.txt`). One
that needs a component of another language also needs a job of `ci.yml` that builds
them and runs it: the same script says so before the merge.

The base is the merge base with `origin/main`; fetch first. Set `CHECK_BASE` to
an explicit PR base when needed. Checks include staged, unstaged and untracked
changes, and scan the commits introduced since that base for personal
filesystem paths. Set `WASMKEEP_TEST_THREADS=N` to cap the threads of every
nextest run the script starts (`--test-threads N`) on a loaded or small
machine.

The cluster tests can hold hundreds of WebSockets, including both ends of
forwarded connections, in one process. A soft open-file limit of 2,048 is
too small for those fixtures. Check `ulimit -Sn` and `ulimit -Hn`; when the
hard limit permits it, run `ulimit -Sn 8192` in the shell that starts the
tests. This changes that shell and its children, not the system settings.

An opt-in TypeScript interoperability smoke is available separately:

```sh
python3 scripts/typescript-validation.py --output ../typescript-validation-results
```

Use a disposable checkout on disk and a new output directory outside that checkout.
The runner always installs the SDK's exact lockfile with `npm ci`, checks and tests
the SDK, audits dependencies, and runs the external packed-package consumer test.
It then builds fresh counter actors and todo fronts through the checkout SDK CLI
on QuickJS and StarlingMonkey and runs six exact cases from `languages`,
`todo_front`, and `new_project` on the real host with `WASMKEEP_REQUIRE_LANGS=1`.
Missing components or missing, extra, or ignored selected tests fail the run.
Existing outputs at those four component paths are archived in the evidence
directory before rebuilding. Logs, source and lockfile hashes, tool versions,
component hashes, and failures are retained there; an existing evidence directory
is never reused. `WASMKEEP_TEST_THREADS` and `CARGO_BUILD_JOBS` default to four
and accept positive integer limits. The runner unsets `CARGO_TARGET_DIR` for child
commands so nested guest builds keep their own default targets, and inherits any
configured compiler cache wrapper.
On interruption, it stops only the active command's own process group, with a
bounded TERM/KILL cleanup, and retains an interrupted result and command logs.

This smoke does not change `check.sh` or CI routing and does not establish broad
compiler, connector, platform, or ignored load-test coverage. It does not replace
the normal checks or classify which dependency changes are safe to narrow.
Its orchestration tests use command stubs and require no npm or Cargo builds:
`python3 -I scripts/test_typescript_validation.py`.

For a read-only report of the whole change set and npm dependency delta:

```sh
python3 scripts/typescript-changes.py --base origin/main
python3 scripts/typescript-changes.py --base BASE --head HEAD
```

The default includes committed, staged, unstaged and untracked paths. An explicit
`--head` inspects only that committed range; both modes use the merge base and
retain paths changed and reverted within the range. The report compares the
base-to-head lockfile, then the index and worktree separately so staged changes
cannot be hidden by an unstaged reversal. It identifies known compiler/engine
packages and leaves other dependency changes unclassified. Unsupported lockfiles
retain the broad recommendation; Git lookup errors exit nonzero. Intermediate
commit dependency deltas are not certified. Every report keeps `route: broad`:
this diagnostic does not change the smoke runner, `check.sh`, or hosted CI.

The WIT files are edited in one place, `crates/wasmkeep-wit/wit`. The Rust,
TypeScript, Go and Python SDKs each ship a tracked copy, because a published
package cannot read files outside its own directory; the Go copy adds
`tinygo.wit`, whose text is in `scripts/sync-wit.py`. After a WIT change, or to
repair a copy, never edit the copies by hand:

```sh
python3 scripts/sync-wit.py           # rewrite every copy that differs
python3 scripts/sync-wit.py --check   # report changed, missing or extra files
```

`./scripts/check.sh` runs the second form on every change. This syncs the WIT
only: the bindings generated from it are refreshed by `npm run sync` in
`sdks/typescript` and by `sdks/go/scripts/generate.sh`, which also sync their
own copy.

Before merging, run the affected checks and the light `./scripts/check.sh`
on the final change, then require the branch-protection checks on its latest
commit and merge-queue entry. Keep code, tests and documentation for one topic
in the same PR. Recheck changed inputs or failures; avoid repeating successful
checks on unchanged inputs or waiting for optional jobs.

`./scripts/check.sh --full` is available for a broader local validation pass.
It is not required locally for every merge. It adds all
workspace tests, scanner/runner tests, every guest SDK's unit tests,
200-seed simulations, the exact CI MSRV
check, dependency checks and the full docs site, and builds every example and
language whose tools are installed (the ones it skipped are listed as not run;
`CHECK_SKIP_LANGS=1` skips them all). It does not replace CI's OS and
architecture matrix, S3/failover tests (`--s3`), the suites gated on a
PostgreSQL (`--connect`: the database `WASMKEEP_TEST_POSTGRES_URL` names, or
one started with docker or podman, else listed as not run), LTX Go
conformance, or real-bucket durability validation. Run the relevant additional checks
for changes in those areas. The light documentation check validates relative
links and Markdown anchors, not remote links.

Hosted CI (GitHub Actions) supplies the shared validation below. Only a
release needs the full-suite gate on its selected commit; new work can proceed
while post-merge CI runs. Check names and required status come from the
repository rules, not elapsed time:

- **On a pull request**: format, clippy, MSRV, the simulations, the
  examples, dependency and licence checks, the docs site, the
  publication backstop described below, the LTX conformance, the workspace
  tests on Linux x86_64, in shards (`test (ubuntu-latest)` passes when
  every shard did), the S3 suites, and the cluster suites built as the next
  minor release.
  A test that fails once is run again and reported as flaky. The
  dependency check reads the security advisories only when the pull
  request changes a `Cargo.lock` or `deny.toml`. A pull request that
  changes only documentation, benchmark result files, the two release
  workflows or the CodeQL workflow and its configuration (the list is in
  `scripts/ci-changes.sh`) runs script tests, the docs site and publication
  checks; code jobs are skipped. A pull request that touches an SDK, a
  shared vector file or the WIT also runs the native unit tests of the
  Python, Go, Zig and TypeScript SDKs (`SDK unit tests`). An SDK that does
  not read a vector file, or lacks a function of the WIT, fails unless
  `sdks/gaps.txt` names an issue. CLA verification is separate.
- **In the merge queue**: required checks validate the proposed merge into
  current `main`. Classification includes earlier entries in the same queue
  group, so a docs-only PR behind code can inherit code checks. Enqueue after
  an almost-finished code entry when that avoids a redundant broad run. Merge
  when required checks pass; optional jobs do not hold the merge.
- **On a push to `main` or to a `release/**` branch**: the full suite but
  macOS. That adds the tests on Linux arm64 (with no retry on either
  platform), the advisories, every language, the longer TypeScript tests
  and the PostgreSQL suites. The job `full suite` passes when every one of them
  did; a release needs it on its commit ([releasing](docs/releasing.md)).
  Only the latest commit runs: a newer push replaces the run in progress,
  except for a release commit's. A failure there is fixed forward.
- **Nightly, and by hand**: the same, plus the tests on macOS.
- **The benchmark comparison** (base against the change) runs on a pull
  request labelled `bench`.
- **CodeQL**: weekly and by hand, with results in test code dropped
  before the upload (`scripts/filter-sarif.py`).
- **Nightly only**: every simulation for 20,000 seeds, the toolchain image,
  and the tutorials, run as written. `./scripts/test-tutorials.sh`
  runs each page in `docs/tutorials/`, `docs/build/` or `docs/deploy/` that has a test in
  `scripts/tutorials/` (the blocks marked `<!-- test: ID -->`, as a reader
  pastes them) and checks the output the page promises. Run it when you
  change a tutorial or the commands it uses; it skips a tutorial whose
  tools (moto, for the cluster one) are missing, and says so.
- **By hand, on a release candidate only**: `./scripts/mixed-version.sh`,
  three nodes moved one at a time from the previous release to the
  candidate and one moved back
  ([the mixed-version check](docs/releasing.md#the-mixed-version-check)).
  It gates the tag of a release that changes cluster behaviour (the
  protocol, a bucket format or the cluster code). It runs on a workstation, alone, and is
  not part of CI or of `check.sh`.
- **A release** needs a passing run on its commit.

## Code rules

- Edition 2024. `unwrap`, `expect` and `panic!` are denied outside tests. Unit
  tests get this for free; integration tests (`tests/*.rs`) and benches start
  with `#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]`.
- `#![forbid(unsafe_code)]` in every crate except `wasmkeep-runtime`, where each
  `unsafe` block needs a `// SAFETY:` comment, and `wasmkeep-sdk`, which denies
  unsafe everywhere except its wit-bindgen generated `bindings` module.
- Library crates use `thiserror`; `anyhow` only in `wasmkeep-cli`.
- `wasmkeep-runtime` and `wasmkeep-storage` never depend on hyper, `tokio::net` or
  `wasmkeep-cluster`.
- Every host function a guest can call is declared in `wasmkeep-wit` first.
- A new dependency needs a one-line justification in the pull request.
- A change to how many bucket requests an operation of an actor makes, or waits for one after
  the other, changes its line in the
  [request ledger](crates/wasmkeep-server/tests/request_ledger.md); one to what a node asks for
  at rest changes `model` in `bench/idle-requests.py`.

## Pull requests

- Branch from `main`, keep the change small, and expect a squash merge. The
  maintainers' own changes land in batches: several reviewed changes, tested
  together, in one pull request.
- Use [Conventional Commits](https://www.conventionalcommits.org) for the title,
  e.g. `feat(runtime): pre-compile components to the cache`.
- A change that users notice has an entry in `docs/changelog/unreleased.md`, one
  to three lines, and none in `CHANGELOG.md`, which is written at each release
  ([the changelog](docs/releasing.md#the-changelog)).
- Checklist: tests added or updated, docs updated, WIT change noted, benchmark
  impact noted.
- Changes to the WIT world, the bucket layout or the config schema are decided
  in an ADR ([docs/adr](docs/adr)). Open an issue to discuss such a change
  before writing it.
- `CHANGELOG.md` and files under `bench/` and `docs/` must omit personal
  filesystem paths. Use
  relative paths or `[repo]`/`[scratch]` placeholders, stage the intended files,
  and run `python3 -I scripts/check-benchmark-paths.py` before committing.
  The check reads the index, so an unstaged redaction does not hide private
  staged content. Reviewed system paths, documented product routes and
  documentation-site links are allowed; test files are scanned too.

To run this check automatically before local commits, opt into the repository
hook with `git config --local core.hooksPath .githooks`. If you already use a
hook manager, invoke `python3 -I scripts/check-benchmark-paths.py` from your
existing pre-commit hook instead of replacing it. Use isolated Python mode
(`-I`) so local modules and `PYTHONPATH` cannot shadow the checker's imports.

`./scripts/check.sh` also checks the files introduced or modified by every
commit since its base with
`python3 -I scripts/check-benchmark-paths.py --range BASE..HEAD`. A path
removed in a later commit still fails. A CI job runs the same range check on
the commits each push or pull request introduces, as a backstop; it runs
after the push, so it cannot prevent one. Review
artifacts for other private information too, since this guard checks
filesystem paths only.

## Contributor agreement

Contributions need a signed **Contributor License Agreement** ([CLA.md](CLA.md)).
The CLA check, the commit status `cla/verified`, requires every commit
author of a pull request, and its opener, to have signed, and each
commit's author email must be linked to a GitHub account. A co-author
named in a `Co-authored-by:` trailer must have signed too, and the
trailer must use their GitHub no-reply address
(`ID+login@users.noreply.github.com`, shown in their GitHub email
settings), the only address the check can map to an account; otherwise
remove the trailer. To sign, post
this exact comment on the pull request (once; it covers all your later
contributions):

    I have read the CLA Document and I hereby sign the CLA

The check then runs again on every open pull request you opened,
authored or co-authored a commit in; comment `recheck` to run it yourself (after linking
an email, say). If the check fails, its Details link says who has not
signed and what to do. It runs from the base branch and never runs a pull
request's code, so a change to the workflow or its script takes effect
only once merged.

You keep the copyright in your work; the CLA lets the project ship it under Apache-2.0 and also under commercial
licenses ([ADR 0004](docs/adr/0004-cla-for-dual-licensing.md) explains why).

## License

The project is licensed under the [Apache License 2.0](LICENSE). The name is
not: see [TRADEMARK.md](TRADEMARK.md).
