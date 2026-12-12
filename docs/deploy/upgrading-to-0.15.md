# Upgrading to 0.15.0

0.15.0 is not released yet. This page grows with it: each change that
an operator meets during the roll is added here as it lands, and the
page is complete when 0.15.0 is tagged. Until then, the current release
is 0.14.1 and its page is [upgrading to 0.14.0](upgrading-to-0.14.md).

The supported pair will be **0.14.x to 0.15.0**, one node at a time:
start with every served app finalized at 0.14, and use a 0.14.1 or later
`wasmkeep` for deploys, collections and restores during the roll.

What 0.15.0 changes for an operator, in one list:

- **A connection URL may list several hosts** (`db1:5432,db2`, up to
  eight; [PostgreSQL](../connect-postgres.md#declare-the-binding-set-its-url),
  [Redis](../connect-redis.md#declare-the-binding-set-its-url)). During the
  roll `wasmkeep secrets set` and `reset` refuse such a URL, naming the
  node of 0.14 that blocks, and before the finalize naming the floor: a
  node of 0.14 cannot read it and would fail that binding's calls. Run
  `wasmkeep cluster upgrade finalize` once every node runs 0.15, then
  set it. A node's own `--connection` file is not gated; give it such a
  URL only once that node runs 0.15.
