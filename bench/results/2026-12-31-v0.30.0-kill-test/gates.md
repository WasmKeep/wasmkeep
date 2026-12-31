# Kill test of 0.30.0: the gates

Written and committed before any run on the servers. They do not change once a run has
started; a correction to the tools after that is listed in the results with its reason.

**The lines of each cell and what makes it void are those of [0.29.0](../2026-12-30-v0.29.0-kill-test/gates.md),**
where nothing else is said here. New are actors that nobody uses, in the last cell.

## What runs

- **The published file:** `wasmkeep-0.30.0-x86_64-unknown-linux-gnu.tar.gz`, checked against
  the release's `SHA256SUMS` and its provenance attestation. SHA-256 of the archive
  `4198f1cc10e6d79fdfccb66e9a8bbdbb8cff06ab81cf6bd2b02c247512b39a5a`, of the `wasmkeep` in it
  `ce74cf1cb5b818854ef76b5283085f80a5310c3ded0a540525fa1747904df9e2`. The guests, `ledgerload`
  and the harness are built from the source of the tag. `bench/kill` is that of this commit.
- **The version before,** which the nodes of many deaths begin with: the published 0.29.0,
  checked the same way: the archive
  `9999eb5b8903bf47b9e8319f3a6d960938391b7a45dfb273b03d00ccd3238bd0`, the `wasmkeep` in it
  `97dd26e47d398be712d923277bfefce6f314a1e32a8dd89f36de3600a10b0fbb`.
- The same three servers and bucket as for 0.29.0, a new prefix for each cell.

## The cells

The seven of 0.29.0 on the servers, with the same lengths, kills and order: about five and a half hours if nothing is run
again. The upgrade under load goes from 0.29.0 to 0.30.0. *Paused owner* and *moving clock* run on one workstation, as before.

## Lines that are new

**Old tenures, short history:** its nodes keep an unused local copy for one hour, not for seven days, and beside the load
are [60 actors that nobody uses](../../kill/PLAN.md#unused-copies-the-gates). They have a verdict of their own.

## Reported and not judged

What is reported for 0.29.0. The pause after a kill in *many deaths* depends on what else the servers do in those hours, so it
is only compared with 0.29.0's, whose test ran the same cells beside it. **No difference is expected:** nothing in 0.30.0
is about it.
