# Kill test of 0.29.0: the gates

Written and committed before any run on the servers. They do not change once a run has
started; a correction to the tools after that is listed in the results with its reason.

**The lines of each cell and what makes it void are those of [0.28.0](../2026-12-30-v0.28.0-kill-test/gates.md),**
where nothing else is said here. New is one cell with six nodes, two cells on one machine, and a
stricter end of every cell.

## What runs

- **The published file:** `wasmkeep-0.29.0-x86_64-unknown-linux-gnu.tar.gz`, checked against
  the release's `SHA256SUMS` and its provenance attestation. SHA-256 of the archive
  `9999eb5b8903bf47b9e8319f3a6d960938391b7a45dfb273b03d00ccd3238bd0`, of the `wasmkeep` in it
  `97dd26e47d398be712d923277bfefce6f314a1e32a8dd89f36de3600a10b0fbb`. The guests, `ledgerload`
  and the harness are built from the source of the tag. `bench/kill` is that of this commit.
- **The version before,** which the nodes of many deaths begin with: the published 0.28.0,
  checked the same way: the archive
  `6dba5e6e4662296cf173e2aa6fc1e460bf77a73be421d1e19fc17cbaaa7263e4`, the `wasmkeep` in it
  `7de4e678b783b00a96f56d9b379be3400604498bf46a1d16fed717a88de4789d`.
- The same three servers and bucket as for 0.28.0, a new prefix for each cell.

## The cells

About five and a half hours if nothing is run again.

| Part | Cell | What happens | Kills |
| --- | --- | --- | --- |
| 1 | **Many deaths, with an upgrade** | 7,200 s; from 0.28.0 to 0.29.0, finalized under the load | 39 |
| 1, beside it | **Apps that begin with this version** | 2,280 s; a plain and an encrypted app with files, jobs and limits, created by 0.29.0 | 12 |
| 1, after that one | **A node and its witness** | 12 rounds, 4 of each ending | 24 |
| 1, after those | **Uploads that hang, and what a read said** | 6 rounds `hung`, then 4 rounds `told` | 16 |
| 2, alone | **Starts** | 1,680 s; each node stopped twice in a row, three SIGKILLs | 3 |
| 3, alone | **Six nodes** | 1,320 s; two nodes on each server: one killed, then both of one server at once | 3 |
| 4, alone | **Old tenures, short history** | 6,900 s with 300 s of history: a, b, c, a, b, c killed, 930 s apart; then a clean stop of a | 6 |
| On one workstation | **Paused owner**, and **moving clock** | [their own lines](../../kill/PLAN.md#a-live-owner-the-gates) | none |

## Lines that are new

**Every cell:** the last look at the nodes is taken while they still serve, and is the one that is judged. Each node
gives readable metrics at it, and both apps go by their ownership records on every node. A question that no node
came to in a cell is written down as not tried, not as passed.

**Six nodes:** the [lines of the plan](../../kill/PLAN.md#six-nodes-the-gates).

## Reported and not judged

What is reported for 0.28.0. The time from a kill to the first acknowledged write stands beside 0.28.0, by
`bench/kill/pause.py`. **A somewhat shorter pause is expected:** two waits that served nothing are gone, and a wake asks for
the ownership records while it acquires the actor.

For six nodes: how many of the five others took actors of the node that died, and how many actors had their owner and
their witness on the server that died.
