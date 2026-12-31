# Kill test of 0.31.0: the gates

Written and committed before any run on the servers. They do not change once a run has
started; a correction to the tools after that is listed in the results with its reason.

**The lines of each cell and what makes it void are those of [0.30.0](../2026-12-31-v0.30.0-kill-test/gates.md),**
where nothing else is said here. New is a cell for the write mode `gated`, and a stricter rule for when the part about unused
copies is void.

## What runs

- **The published file:** `wasmkeep-0.31.0-x86_64-unknown-linux-gnu.tar.gz`, checked against
  the release's `SHA256SUMS` and its provenance attestation. SHA-256 of the archive
  `8fa9c9ae662588c292df4df609d64b77194ffab253be230054fe001402fb1a52`, of the `wasmkeep` in it
  `806d17b4f9d98912612a227f42e2ae07359613265775c537c91f8b10505160be`. The guests, `ledgerload`
  and the harness are built from the source of the tag. `bench/kill` is that of this commit.
- **The version before,** which the nodes of many deaths begin with: the published 0.30.0,
  checked the same way: the archive
  `4198f1cc10e6d79fdfccb66e9a8bbdbb8cff06ab81cf6bd2b02c247512b39a5a`, the `wasmkeep` in it
  `ce74cf1cb5b818854ef76b5283085f80a5310c3ded0a540525fa1747904df9e2`.
- The same three servers and bucket as for 0.30.0, a new prefix for each cell.

## The cells

| Order | Cell | Length of its load | Beside it |
| ---: | --- | --- | --- |
| 1 | **Gated answers** (new) | 40 min, 9 kills | nothing |
| 2 | Many deaths, begun on 0.30.0 and upgraded under load | 2 h, 39 kills | 3, 4 and 5, one after the other |
| 3 | Apps that begin with this version | 38 min, 12 kills | 2 |
| 4 | A node and its witness | 12 rounds | 2 |
| 5 | Uploads that hang, and what a read said | 10 rounds | 2 |
| 6 | Starts | 28 min, 6 actions | nothing |
| 7 | Six nodes | as for 0.30.0 | nothing |
| 8 | Old tenures, short history, and unused copies | 1 h 55 min, 6 kills | nothing |

About six hours if nothing is run again. *Paused owner* and *moving clock* run on one workstation, as before.

## Gated answers: the gates

Four ledgers with 32 callers each and twenty with one caller, in a class with `writes = "gated"`, on three nodes that are killed in
turn (`bench/kill/gated.py`). `gated_check.py` judges, from the callers' logs, the receiver's log and the readings. The mode promises
that [nobody is told of a write that can still be lost](../../../docs/what-saved-means.md#opt-in-to-gated-writes). So:

- **Nothing that was told is lost or renumbered.** Each number in an answer, on a socket, in another actor's rows after a call, and in a
  request that the receiver got, stands with the same operation in every later reading: after each kill, at the end from the bucket at
  once, through each node, and from the bucket with every node stopped.
- **Nothing is there twice, unsent or out of order.** No duplicate id, no hole in the sequence, no id that no caller sent, and a write
  sent after another was answered has the higher number. What one reading showed, the later ones show unchanged.
- **Every request ends within 120 s,** also those that the killed node held.
- **Every ledger can be read, and takes a new write, within 120 s of each kill** and before the next one, through a node that lives.
- **Each kill is a kill:** nine times SIGKILL, in the order a, b, c, and each node is ready again before the load ends. At the end each
  node takes a last write and stops cleanly, and the deep verification of the bucket finds nothing.
- **Every caller was served:** each of the 148 has at least one acknowledged write.
- **The mode was on, at the start and at the end:** the app's upgrade floor is 0.31, its records carry heads, the class is `gated`,
  and all three nodes announce the mode.

**Void,** if no gate fails, when the test did not put the mode to the test: fewer than five of the nine kills hit a node that held at
least two answers back, the load was not whole, nothing was observed on one of the three other ways out (socket, call, request),
or the count of uploads was not sampled. Also when the guard of the servers stopped the cell.

## Unused copies: when the part is void

By the nodes' logs, copies of at least 30 of the [60 actors that nobody uses](../../kill/PLAN.md#unused-copies-the-gates) were removed
for want of use, some of each write mode, by at least two nodes. Otherwise void. The gate itself is unchanged. The rule for 0.30.0
counted copies of any actor. The 60 are written eleven minutes after the start, since a new node removes only copies written later
than about ten minutes after its own start.

## Expected, reported and not judged

- **Gated answers:** acknowledged writes a second for each ledger, and answers for each upload. Expected: a ledger with 32 callers gets
  several answers from one upload, one with a single caller about one. The time from a kill until every ledger was read again.
- **The pause after a kill in many deaths,** compared with that of 0.30.0, whose test ran the same cells beside it. No difference is
  expected: no class of that cell is `gated`.
- **The bucket and the machines:** every five seconds each server times one small read or one listing of the bucket, and notes its CPU,
  disk wait and stolen time, all through the test. It is there to tell a slow bucket from a slow machine.
