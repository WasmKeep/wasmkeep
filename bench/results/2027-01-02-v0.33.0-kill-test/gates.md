# Kill test of 0.33.0: the gates

Written and committed before any run of it on the servers. They do not change once a run has
started; a correction to the tools after that is listed in the results with its reason.

**The lines of each cell and what makes it void are those of [0.32.0](../2027-01-01-v0.32.0-kill-test/gates.md),**
where nothing else is said here. No cell is new.

## What runs

- **The release candidate, before the release:** version 0.33.0, built by `scripts/build-portable.sh`, as the release workflow
  does. SHA-256 of the `wasmkeep`: `3e21169771dffabbb14d46c6469252d297af425ed3a53991706c533bb91f8ed7`. It is not the published file. If the
  code of the program changes before the tag, the results say what changed, and the cells it touches run again.
- **The version before,** which the nodes of many deaths begin with: the published 0.32.1, checked against `SHA256SUMS` and
  its provenance attestation: the archive `ff37b32197a6b1fde7946ed642114cf425948e25bfe5feb572f559d0c4fba7cc`, the `wasmkeep` in it
  `702bd12f97fa8d4f582703ca2bc6270fe6d9127e830116782638855e220a6eb4`.
- The guests, `ledgerload` and the harness are of this branch. The same three servers and bucket as for 0.32.0, a new prefix
  for each cell.

## Why this version has one

0.33.0 changes when a `gated` answer may leave, and how an owner takes its actor again from its own copy in `peer-held` classes.

## The cells

| Order | Cell | Length of its load | Beside it |
| ---: | --- | --- | --- |
| 1 | Many deaths, begun on 0.32.1 and upgraded under load | 2 h, 39 kills | 2 and 3, one after the other |
| 2 | Apps that begin with this version | 38 min, 12 kills | 1 |
| 3 | Uploads that hang, and what a read said | 10 rounds | 1 |
| 4 | Starts | 28 min, 6 actions | nothing |
| 5 | Six nodes | as for 0.32.0 | nothing |
| 6 | Old tenures, short history, and unused copies | 1 h 55 min, 6 kills | nothing |
| 7 | A node and its witness | 12 rounds | nothing |

**Gated answers ran already,** earlier the same day and three times as long: [two hours, 29 kills, and a bucket that
stops](../2027-01-02-gated-writes/README.md). That build lacks one later repair, which touches `peer-held` classes alone. So the cell
is not in this run.

*Paused owner* and *moving clock* run on one workstation, as before.

## Expected, reported and not judged

- **Uploads that hang:** one round of 0.32.0 failed. 0.32.1 repaired it, and this cell passed with the repair. It should pass.
- **The pause after a kill in many deaths,** compared with that of 0.32.0. No difference is expected.
- **The bucket and the machines,** as for 0.32.0.
