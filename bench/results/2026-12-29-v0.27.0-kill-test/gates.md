# Kill test of 0.27.0: the gates

Written and committed before any run on the servers. They do not change once a run has
started; a correction to the tools after that is listed in the results with its reason.

**The cells, their lines and what makes them void are those of [0.26.0](../2026-12-29-v0.26.0-kill-test/gates.md),**
with the tools of the tag, which are the same. What is different is said here.

## What runs

- **The published file:** `wasmkeep-0.27.0-x86_64-unknown-linux-gnu.tar.gz`, checked against
  the release's `SHA256SUMS` and its provenance attestation. SHA-256 of the archive
  `cd3d3c0cc53769459d9ee8d131dc1261331618d454b19da1c5ddd6b22d564ae3`, of the `wasmkeep` in it
  `e33b3f66ded76b30600fd6ac224ca2f9ebe906766b664fbb892a5981fbedf82f`. The guests, `ledgerload`
  and the harness are built from the source of the tag.
- **The version before,** which the nodes of many deaths begin with: the published 0.26.1,
  checked the same way: the archive
  `3a5c4e1fa9406f1b3a3b8a73faeef758b74f1cdfdec4ae15512f3b7994cf1c71`, the `wasmkeep` in it
  `5b2990979e8c02b008a61f14137ec26d672109cfe750d7906c8d95146a7fee30`.
- The same three servers and bucket as for 0.26.0, a new prefix for each cell.

## The cells

About two hours and three quarters if nothing is run again.

| Part | Cell | What happens | Kills |
| --- | --- | --- | --- |
| 1 | **Many deaths, with an upgrade** | 7,200 s; from 0.26.1 to 0.27.0 and finalized, under the load | 39 |
| 1, beside it | **Apps that begin with this version** | 2,280 s; a plain and an encrypted app with files, jobs and limits, created by 0.27.0 | 12 |
| 1, after that one | **A node and its witness** | 12 rounds, 4 of each ending | 24 |
| 1, after those | **Uploads that hang** | 6 rounds | 6 |
| 2, alone | **Starts** | 1,680 s; each node stopped twice in a row, three SIGKILLs | 3 |

**Left out: old tenures with a short history,** as for 0.26.0.

**Not covered: `state seal --files`,** which encrypts the files of an app that is there already and is new in 0.27. It waits for an
hour twice, for links that are out and for writes that are on their way, so with kills it needs a
cell of more than two hours of its own. In this test the encrypted app is encrypted from its first deploy.

## Reported and not judged

What is reported for 0.26.0. The time from a kill to the first acknowledged write stands beside 0.26.0, by
`bench/kill/pause.py`. Both runs had the same company on the machines. No difference is expected: nothing of a takeover changed.
