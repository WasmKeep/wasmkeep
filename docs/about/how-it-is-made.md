# How WasmKeep is made

I wanted a Durable Objects-style platform I could run myself, with actors
in languages with WASI 0.2 component toolchains and their data in a bucket
I own, without a WasmKeep service fee. WasmKeep is that. It also shows
how far infrastructure software can go when AI writes most of the code under a
human's design and review.

It started from a design document I wrote: the architecture, the
guarantees, the milestones and the rules of the codebase. Its decisions are
recorded in the [ADRs](../adr/). It is written with AI models: Claude in
Claude Code wrote most of it, Codex built many of its features and
reviewed much of the rest, and Kimi helped with parts and reviews. I set the direction
and the priorities, take the decisions the ADRs record, and review and
merge every change; the models write most of the code, the tests and the
docs.

The rules are those of any serious codebase, applied strictly:

- **Finished changes land in batches.** Several reviewed changes are tested
  together and go to `main` as one pull request, with the required hosted checks
  on its last commit; each change keeps its own tests and docs. Full CI runs
  after the merge and on release branches, adding the other Linux architecture,
  S3, PostgreSQL and language suites; macOS runs nightly. A release requires the
  full-suite gate on its selected commit, or on its parent when the release
  commit changes only version numbers and notes
  ([the validation flow](../../CONTRIBUTING.md)).
- **A bug fix starts with a failing test**; anything about ordering,
  leases or failover gets a simulation case.
- **Risky changes get adversarial reviews**: independent reviewers that
  try to break a design or a diff, each finding checked before it counts.
  The lease redesign in [ADR 0020](../adr/0020-one-lease-per-node.md)
  went through several rounds.
- **Numbers come from files** written by the benchmark scripts, never
  from memory, and the docs say what was not measured.
- **Decisions are written down** in the ADRs, including the ones revised
  after a mistake.

Branch commits and release tags are signed with my key; pull requests
are squash-merged, so commits on main carry GitHub's signature. They are
in my name: I answer for every one of them.

Who did what is under [Authors](../../README.md#authors).
