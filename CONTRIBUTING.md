# Contributing to WasmKeep

Thank you for helping. In short:

1. For anything bigger than a small fix, [open an issue](https://github.com/WasmKeep/wasmkeep/issues)
   first. The [roadmap](ROADMAP.md) says what is planned and what is not.
2. Branch from `main`. Keep the change small, with its tests and docs.
3. Run `./scripts/check.sh`.
4. Open a pull request. Sign the [contributor agreement](#contributor-agreement)
   with one comment.

New here? Read the [overview](docs/overview.md), the
[concepts](docs/build/concepts.md), [how a cluster works](docs/operate/cluster.md),
and the [design decisions](docs/adr) that touch your change.

## Set up

```sh
./scripts/doctor.sh                  # says which tools are missing, installs nothing
npm ci --prefix sdks/typescript      # some Rust tests build TypeScript actors
ulimit -Sn 8192                      # the cluster tests open many sockets
cargo build --workspace
cargo nextest run --workspace        # never cargo test
```

`rust-toolchain.toml` picks the Rust version. Only the separate simulation
suite uses `cargo test`.

## Check your change

`./scripts/check.sh` looks at what you changed since `origin/main` and runs
what that needs: links for docs, format, Clippy and affected tests for Rust,
simulations for leases and replication, an SDK's own tests for an SDK. It ends
with a list of what it did not run.

| Command | When |
| --- | --- |
| `./scripts/check.sh` | Before every commit |
| `./scripts/check.sh --full` | A wider check: every test that needs no bucket or database, examples, SDKs, simulations and the docs site |
| `./scripts/check.sh --s3` | You changed how WasmKeep uses a bucket |
| `./scripts/check.sh --connect` | You changed the PostgreSQL connector |
| `./scripts/test-tutorials.sh NAME` | You changed a tutorial or a command in it |
| `python3 scripts/typescript-validation.py --output DIR` | You changed the TypeScript SDK or its tools. Use a throwaway checkout, and a new `DIR` outside it |

- `CHECK_BASE` sets another base. `WASMKEEP_TEST_THREADS=4` limits the threads
  on a small machine. `CHECK_SKIP_LANGS=1` leaves out the other languages.
- If a tool is missing, the script stops or skips that check, and says so.

## Code rules

- Write the failing test first when you fix a bug.
- A change to leases, replication or deploys needs a case in `sim/` or
  `crates/wasmkeep-server/tests/cluster/`.
- Edition 2024. No `unwrap`, `expect` or `panic!` outside tests. Integration
  tests and benches start with
  `#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]`.
- No `unsafe`, except in `wasmkeep-runtime`, where each block needs a
  `// SAFETY:` comment, and in the generated bindings of `wasmkeep-sdk`.
- Libraries use `thiserror`. Only `wasmkeep-cli` uses `anyhow`.
- `wasmkeep-runtime` and `wasmkeep-storage` never depend on hyper, `tokio::net`
  or `wasmkeep-cluster`.
- A new dependency needs a one-line reason in the pull request.
- An SDK change goes into every SDK that has the same feature.

**The WIT files.** Edit them only in `crates/wasmkeep-wit/wit`, and declare a
new host function there first. Then update the copies, never by hand:

```sh
python3 scripts/sync-wit.py          # --check only reports
```

Regenerate the bindings with `npm run sync` in `sdks/typescript` and
`sdks/go/scripts/generate.sh`.

**Tests that need something else.**

- A guest from this repository: ask with `guests::build_guest` or
  `prebuilt::guest`, with the folder and name written out, so that CI builds it
  first.
- A tool, server or component that may be missing: ask with `skips::built`,
  `skips::var` or `skips::need`. A test that only prints "skipped" looks like a
  pass. `scripts/check-skips.py` finds those that no CI job ever runs.

**Bucket requests.** If an actor's operation makes more or fewer requests,
change its line in the [request ledger](crates/wasmkeep-server/tests/request_ledger.md).
For a node at rest, change `model` in `bench/idle-requests.py`.

## Pull requests

- Title: [Conventional Commits](https://www.conventionalcommits.org), such as
  `feat(runtime): pre-compile components to the cache`. We squash.
- If users will notice, add one to three lines to
  `docs/changelog/unreleased.md`. Leave `CHANGELOG.md` alone: it is
  [written at each release](docs/about/releasing.md#the-changelog).
- Say so if you changed the WIT, or if it can affect speed.
- A change to the WIT, the bucket layout or the configuration needs an
  [ADR](docs/adr). Discuss it in an issue before you write code.
- Keep paths of your own computer out of `docs/`, `bench/` and the changelog.
  Write `[repo]` or `[scratch]`. A check refuses them, also when a later commit
  removes them. To check before each commit:
  `git config --local core.hooksPath .githooks`.

## What CI runs

| When | What |
| --- | --- |
| Pull request | Format, Clippy, oldest supported Rust, tests on Linux x86_64, simulations, S3 suites, examples, licences, docs. Docs-only changes run far less |
| Push to `main` | All of it, plus Linux arm64, every language and PostgreSQL. A release needs this green on its commit |
| Every night | All of it, plus macOS, long simulations and the tutorials |
| Label `bench` | Speed before and after your change |

A test that fails once is run again and reported as flaky. The checks that a
merge needs are shown on the pull request. Releases have
[their own page](docs/about/releasing.md).

## Contributor agreement

Post this exact comment on your pull request, once for all your
contributions:

    I have read the CLA Document and I hereby sign the CLA

- You keep your copyright. The [CLA](CLA.md) lets the project publish your work
  under Apache 2.0 and also under commercial licences
  ([why](docs/adr/0004-cla-for-dual-licensing.md)).
- Everyone who wrote a commit must sign, and each commit's email must be linked
  to a GitHub account.
- A `Co-authored-by:` line must use that person's GitHub no-reply address
  (`ID+login@users.noreply.github.com`), or be removed.
- Something changed, such as a newly linked email? Comment `recheck`. If the
  check fails, its Details link says who is missing.

## License

[Apache License 2.0](LICENSE). The name has its own rules: [TRADEMARK.md](TRADEMARK.md).
