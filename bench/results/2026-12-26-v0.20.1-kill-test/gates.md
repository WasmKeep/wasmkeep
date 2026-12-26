# Kill test of 0.20.1: the gates

Written and committed before any run on the servers. They do not change once a run has
started; a correction to the tools after that is listed in the results with its reason.
What the test must contain is [the plan](../../kill/PLAN.md#what-a-minor-release-needs-again),
and most of the lines are those of [0.19.0](../2026-12-25-v0.19.0-kill-test/gates.md). This
page says which, and what differs.

## What runs

0.20.1 is the first release of 0.20 with files: 0.20.0 was tagged and never published.

- **The published file:** `wasmkeep-0.20.1-x86_64-unknown-linux-gnu.tar.gz`, checked
  against the release's `SHA256SUMS` and its provenance attestation. SHA-256 of the archive
  `14e593e14e2800f5d9184c8d9ee36a9854cb091b639652053f1ef911cead85be`, of the `wasmkeep` in it
  `864d30cbde60eab8e484872cbb0eaf8de1bb896d7622e3997196b1eaa0206e51`. Added here once it was
  published and before the first cell. The guests, `ledgerload` and the harness are built
  from the source of the tag, `5cd16848`.
- Three OVH VPS-2 (4 vCPU, 8 GB, Debian 13) in Beauharnois, one node each, mutual TLS
  between nodes, one bucket at OVHcloud Object Storage in the same region, a new prefix
  for each cell. The machines also run another small service, which is not touched.
- The two apps, the classes and the load of 0.19.0.

## The cells

In this order. About five hours if nothing is run again.

| Part | Cell | What happens | Kills |
| --- | --- | --- | --- |
| 1 | **The relay's trial** | one round `hung`. It does not count: it shows that `uploads.py`, which signs every request again, works with this bucket and over TLS | 1 |
| 2 | **Many deaths** | 7,200 s, a node killed every 180 s in turn, down for 75 s | 39 |
| 3 | **Old tenures, short history** | 6,900 s, `--history-retention-secs 300`: a, b, c, a, b, c killed, 930 s apart; then a clean stop of a | 6 |
| 3 | **A node and its witness** | 12 rounds of `pairs.py`, 4 of each ending | 24 |
| 3 | **Uploads that hang** | 6 rounds `hung`, after those 12 | 6 |
| 4 | **Starts, short** | 1,500 s: clean stops of a (300 s), b (480), c (660); SIGKILL of a (840) and b (1,020), each started again at once; SIGKILL of c (1,200), down for 75 s | 3 |

- Many deaths runs alone, each node with 2.5 CPUs and 3 GB, as before.
- In part 3 the cell of old tenures runs beside the two others, which follow one
  another: own processes, ports and prefix, each node with 1.5 CPUs and 2 GB, all
  together at most 3.5 CPUs and 5.5 GB of a machine. In 0.19.0 these ran side by side too.
  Most of the long cell is waiting, and the finest limit in the others is 60 s.
- **Starts runs alone and last.** It reads how long a start waits, and a stop is complete
  only if the bucket answered everything: in 0.19.0 the cells beside it were deleting old
  history, which this bucket does slowly.
- Old tenures as shipped does not run again: the plan says why. An upgrade under load is in no cell.

## Pass

One failed line fails the cell, and so the test. Nothing is run again until green: the
cause is looked for, and the failure is published with the rest.

- **Many deaths, old tenures, Starts:** lines 1 to 9 and 11 of 0.19.0, with line 6 as it
  was [written anew](../2026-12-25-v0.19.0-kill-test/gates.md#starts-a-second-time) for the second run of
  Starts: it is judged by the leases in the bucket, not by the start command. The end of
  each cell is the one described there.
- **A node and its witness:** the eight lines of
  [its own gates](../2026-12-24-v0.18.3-two-nodes-lost/gates.md), unchanged.
- **Uploads that hang:** the seven lines of
  [the plan](../../kill/PLAN.md#uploads-that-hang-the-gates), unchanged.

Reported and not judged: how long a write waited, how long each start took and after
what, how long the slowest restore took, how long each actor took to answer after its
uploads had hung, how many objects were read early.

## Void: not a result

As in 0.19.0, and:

- **Starts: fewer than 2 of its 3 clean stops complete,** or nobody read a lease for more
  than 2.5 s around a change of its process.
- **A round** that is void by its own gates runs again at most twice, with the same nodes,
  ending and kind of kill, under another number. All are listed. The cell needs 4 valid rounds
  of each ending, or 6 `hung`, and an acknowledged write lost in at least 6 of the 8 in which the loss is
  accepted: a test that loses nothing shows nothing about a loss.
- **Old tenures:** at each of the six kills and at the clean stop, at least 10 actors of
  each write mode held for longer than the history is kept. One node that lost its lease
  while the bucket was in trouble made this void once in 0.19.0. That cannot be excluded.
- A cell cut short by its guard or by a failure of its driver.

A void cell is run again at most once, and both are listed.

**Everything stops** if one of the other service's two pages does not answer for 30 s, its
process changes, a disk is 80 % full, a machine has less than 1,000 MB of memory left for
30 s or less than 5 % of its CPU idle over 5 minutes. What was cut is void.

## What went wrong in 0.19.0, and where it is out of the tools

| Then | Now |
| --- | --- |
| Starts, first run, failed: the wait was counted from the start command, and the time to be ready was taken for the wait | `tenures.py` follows the leases in the bucket (`Leases`), and `tenures_check.py` judges by them (`judge_starts`) |
| Starts, both runs, void: too few complete stops. The flushes that are to be cut spoiled some, and the bucket lost answers to deletes | No such flush begins around a stop (`Load.flusher`). The cell runs alone and with an hour of history, so nothing is deleted in it. The bucket may still lose answers: then the cell is void again |
| A node and its witness, first run, failed: `accept-loss --node` also gave up an actor of the round before | `pairs.py` names the actors of its round, and stops no node before each says that it owes the bucket nothing (`landed`) |
| Old tenures as shipped, first run, void: a node had lost its lease in the bucket's bad hour | Nothing in the tools can prevent it. The cell with the short history leaves each node 930 s, three times its history, and is judged by what each node held |

## Before the servers

Each cell was tried on one workstation, short, on three systems of their own with
everything that starts, guards, stops, collects, judges and cleans up, and with a bucket
behind a delay of 15 ms (MinIO, which checks signatures): a build of `main` shortly before
the release. Many deaths, old tenures, uploads that hang and Starts passed. The rounds of a
node and its witness were valid and void as a cell: with a bucket that fast nothing was
lost. A run from which four acknowledged writes had been taken away failed, as it must.

One fault of the tools was found there and corrected: a cell of one round `hung` read its
nodes before they were ready again, and failed for it. A round ends now when they are.
