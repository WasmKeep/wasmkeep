# Kill test of 0.32.0: the gates

Written and committed before any run on the servers. They do not change once a run has
started; a correction to the tools after that is listed in the results with its reason.

**The lines of each cell and what makes it void are those of [0.31.0](../2026-12-31-v0.31.0-kill-test/gates.md),**
where nothing else is said here. No cell is new.

## What runs

- **The published file:** `wasmkeep-0.32.0-x86_64-unknown-linux-gnu.tar.gz`, checked against
  the release's `SHA256SUMS` and its provenance attestation. SHA-256 of the archive
  `b96add45b489af65f346a1a7a71ea097c90a37eef13f8ac6067510b6f480cbac`, of the `wasmkeep` in it
  `9ad872ae6605e82614a0388713e56add06bd12d006b654ac8982a466fbcc6acf`. The guests, `ledgerload`
  and the harness are built from the source of the tag. `bench/kill` is that of this commit.
- **The version before,** which the nodes of many deaths begin with: the published 0.31.1,
  checked the same way: the archive
  `d6e5eba76be875a2eddf3ec9b0bc70be81334dc44f2c7298e1a9076224556bea`, the `wasmkeep` in it
  `09e677a8363b9366cc3264fbdb8eaebb6eeaf23e542f15056a3feee4276279e3`.
- The same three servers and bucket as for 0.31.0, a new prefix for each cell.

## Why this version has one

0.32.0 changes how data is moved. An actor of a class that was `peer-held` or `batched` goes to the class's new mode between
two events, where it kept the old one before. Starts, deletes and the waiting room of `gated` classes changed too. The test does not
change a mode under load: the suites of the release do that.

## The cells

| Order | Cell | Length of its load | Beside it |
| ---: | --- | --- | --- |
| 1 | Gated answers | 40 min, 9 kills | nothing |
| 2 | Many deaths, begun on 0.31.1 and upgraded under load | 2 h, 39 kills | 3 and 4, one after the other |
| 3 | Apps that begin with this version | 38 min, 12 kills | 2 |
| 4 | Uploads that hang, and what a read said | 10 rounds | 2 |
| 5 | Starts | 28 min, 6 actions | nothing |
| 6 | Six nodes | as for 0.31.0 | nothing |
| 7 | Old tenures, short history, and unused copies | 1 h 55 min, 6 kills | nothing |
| 8 | A node and its witness | 12 rounds | **nothing** |

**Changed: a node and its witness runs alone.** How much the two lose together depends on how fast the uploads are. Beside many
deaths it confirmed about half as many writes, in three versions, so its figures could not be compared. Its gates are the same.

About seven hours if nothing is run again. *Paused owner* and *moving clock* run on one workstation, as before.

## Gated answers

The gates are unchanged, but for one line: the app's upgrade floor is **0.31 or later**, and here 0.32. 0.31 is the first
version with the mode.

## Expected, reported and not judged

- **The pause after a kill in many deaths,** compared with that of 0.31.0. No difference is expected.
- **Gated answers:** acknowledged writes a second and answers for each upload, beside those of 0.31.0.
- **The bucket and the machines:** every five seconds each server times one small read, one listing or, new, one write of 16 KiB,
  and notes its CPU, disk wait and stolen time. It is there to tell a slow bucket from a slow machine.
