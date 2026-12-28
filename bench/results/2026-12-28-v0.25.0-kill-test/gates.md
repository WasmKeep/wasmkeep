# Kill test of 0.25.0: the gates

Written and committed before any run on the servers. They do not change once a run has
started; a correction to the tools after that is listed in the results with its reason.

**All five cells of [the plan](../../kill/PLAN.md#what-a-minor-release-needs-again), for the
first time since [0.19.0](../2026-12-25-v0.19.0-kill-test/README.md).** 0.20.1, 0.21.0 and
0.23.1 had one cell each, many deaths. The cells and lines are those written for
[0.20.1](../2026-12-26-v0.20.1-kill-test/gates.md), and the upgrade under the load is that of
[0.21.0](../2026-12-26-v0.21.0-kill-test/gates.md). This page says what is new.

## What runs

- **The published file:** `wasmkeep-0.25.0-x86_64-unknown-linux-gnu.tar.gz`, checked against
  the release's `SHA256SUMS` and its provenance attestation. SHA-256 of the archive
  `b5458c9a44d14b912d8dddd8ba33e18973cfb96b109b39c23ed1cbf6c40892b0`, of the `wasmkeep` in it
  `7fa9fd4ea8b3d66c0fee70e0a281f2b828148d8ac61fef0e693b195dc0ef2fbe`. The guests,
  `ledgerload` and the harness are built from the source of the tag.
- **The version before,** which the nodes of many deaths begin with: the published 0.24.0,
  checked the same way: the archive
  `cf743e722cd21bf07b2ba1c17ec400250565686f950a9c3c4177d914cd0c4b97`, the `wasmkeep` in it
  `9353749c4bdd818fc6462b6c611a019a703ccc81ccc13a9b76752a41cc540924`.
- Three OVH VPS-2 (4 vCPU, 8 GB, Debian 13) in Beauharnois, one node each, mutual TLS
  between nodes, one bucket at OVHcloud Object Storage in the same region, a new prefix
  for each cell. The machines also run another small service, which is not touched.
- The two apps, the classes and the load of 0.19.0.

## The cells

In this order. About five hours if nothing is run again.

| Part | Cell | What happens | Kills |
| --- | --- | --- | --- |
| 1 | **The relay's trial** | one round `hung`. It does not count | 1 |
| 2 | **Many deaths, with an upgrade** | 7,200 s, a node killed every 180 s in turn, down for 75 s. The nodes begin with 0.24.0 and come back as 0.25.0 after their first death; both apps are then finalized under the load | 39 |
| 3 | **Old tenures, short history** | 6,900 s, `--history-retention-secs 300`: a, b, c, a, b, c killed, 930 s apart; then a clean stop of a | 6 |
| 3 | **A node and its witness** | 12 rounds of `pairs.py`, 4 of each ending | 24 |
| 3 | **Uploads that hang** | 6 rounds `hung`, after those 12 | 6 |
| 4 | **Starts, short** | 1,500 s: clean stops of a (300 s), b (480), c (660); SIGKILL of a (840) and b (1,020), each started again at once; SIGKILL of c (1,200), down for 75 s | 3 |

Many deaths and Starts run alone. In part 3 the cell of old tenures runs beside the two
others. Processors, memory and the reasons are as for 0.20.1.

## Pass

One failed line fails the cell, and so the test. Nothing is run again until green: the
cause is looked for, and the failure is published with the rest.

- **Every cell:** the lines [named for it](../2026-12-26-v0.20.1-kill-test/gates.md#pass) for
  0.20.1, unchanged.
- **The upgrade ends under the load:** all three nodes on 0.25.0 and both apps finalized
  within 18 minutes of the start of many deaths.

## Reported and not judged

What is reported for 0.20.1 and 0.21.0, and one comparison: **the time from a kill to the
first acknowledged write of each actor that the dead node held,** in many deaths, beside the
same number from the runs of 0.21.0 and 0.23.1, all three reckoned by one script from the
same files of each run. The bucket was not equally fast in those runs, so the mean time of its
requests stands beside it. It is a number to compare the next version with, not a gate.

## Void

As [for 0.20.1](../2026-12-26-v0.20.1-kill-test/gates.md#void-not-a-result), and many deaths
is void if a node did not begin with 0.24.0, or began with anything but 0.25.0 later. A void
cell is run again at most once, and both are listed.

**Everything stops** if one of the other service's two pages does not answer for 30 s, its
process changes, a disk is 80 % full, a machine has less than 1,000 MB of memory left for
30 s or less than 5 % of its CPU idle over 5 minutes. What was cut is void.

## Before the servers

`bench/kill` and the harness are the files that ran for 0.23.1. The parts that did not run
then, from part 3 on, are tried on one workstation, short, with these published files and a
bucket behind a delay of 15 ms, before they begin on the servers: 0.25 writes a record of
each change that a command makes, and these cells use commands. If that trial makes a
correction to the tools necessary, it is listed in the results.
