# The five kill-test cells on 0.25.0

Three nodes on three servers and a real S3-compatible bucket, on
2026-12-28, using the published 0.25.0 binary. **Four cells passed;
the startup cell was inconclusive.** This is not five passing cells.
The [plan](../../kill/PLAN.md) defines the failure modes and their gates.
The [gates of this run](gates.md) were committed before its first cell, and
none was changed.

| Cell | Completed coverage | Result |
| --- | --- | --- |
| Many deaths | Two hours, 39 SIGKILLs, upgrade from 0.24.0 under load | PASS ([verdict](verdict-many.txt)) |
| Old tenures, short history | 115 minutes, six SIGKILLs, seven actions, 300 s history retention | PASS ([verdict](verdict-short.txt)) |
| A node and its witness | Four valid rounds each of return, permanent loss and late return; three additional void rounds retained | PASS ([verdict](verdict-pairs.txt)) |
| Uploads that hang | Six valid rounds | PASS ([verdict](verdict-hung.txt)) |
| Starts | Three requested stops and three SIGKILLs; no stop met the complete-stop coverage requirement | **VOID** ([verdict](verdict-starts.txt)) |

One [round of hanging uploads](verdict-trial.txt) before them tried the tools. It passed
and does not count.

The checkers and ledger checker used by the run are byte-for-byte those
in tag `v0.25.0`. Rechecking the saved inputs reproduced all five verdicts
exactly, including the void result. The tested binary's SHA-256 is
`7fa9fd4ea8b3d66c0fee70e0a281f2b828148d8ac61fef0e693b195dc0ef2fbe`.

## Many deaths

The soak driver reported 377,033 acknowledged durable writes, no lost
acknowledged write, no duplicate value and no stale takeover read. Its
ledger and room checks also found no missing or duplicated acknowledged
entry when read through the nodes and from the bucket alone.
`cluster verify --deep` passed. All three nodes began on 0.24.0 and were
upgraded and finalized while the load and kills continued
([log](upgrade.txt)).

There are two counts of durable writes. **377,033** is what the soak driver itself got
acknowledged. Beside it ran three ledgers and a chat room with their own clients, which
got another 180,234. The cell as a whole acknowledged **557,267**, each checked, and the
earlier reports give that second kind of number.

Plain writes have a different guarantee: 24 acknowledged plain writes
in the batched ledger were lost. No plain ledger entry was applied twice.

Time from a kill to the first subsequent acknowledgement, among affected
actors, in seconds:

| Mode | p50 | p99 | Maximum |
| --- | ---: | ---: | ---: |
| Strict | 17.01 | 19.98 | 20.75 |
| Batched | 17.82 | 21.87 | 22.61 |
| Peer-held | 16.45 | 18.94 | 19.54 |
| Room | 20.55 | 24.78 | 25.65 |

These are pooled actor observations across 39 kills, not 39 independent
throughput trials. [metrics.csv](metrics.csv) keeps the original integer
values, units and cell verdicts, including restore counts and acknowledgement timing.
This run does not establish a performance difference from another release.

### Beside 0.21.0 and 0.23.1

The gates asked for one comparison: the time from a kill to the first acknowledged write
of each actor in the ledgers that the dead node held. One script reckoned all three runs from
their own logs. Each had 39 kills under the same load, on three days, with a bucket that
was not equally fast:

| | 0.21.0 | 0.23.1 | 0.25.0 |
| --- | ---: | ---: | ---: |
| Ledgers, median | 16.6 s | 17.3 s | 17.1 s |
| Ledgers, 90th percentile | 18.4 s | 19.4 s | 18.9 s |
| Rooms, median | 19.5 s | 21.4 s | 20.6 s |
| Rooms, 90th percentile | 21.9 s | 24.3 s | 22.9 s |
| Mean PUT that succeeded | 111 ms | 203 ms | 126 ms |
| Mean GET | 33 ms | 51 ms | 37 ms |
| Mean DELETE | 26 ms | 43 ms | 28 ms |

**Whether 0.25.0 is slower than 0.21.0 cannot be told from this.** The actors of one kill
are not independent, so the 39 kills were compared. The mean pause was 0.46 s longer.
0.16 s of that is chance: how long before its death a node had last renewed its lease. The
other 0.30 s could be anything from -0.05 to +0.65 s (95 %). For 0.23.1 the difference is
there, 0.60 s (0.21 to 0.99), in the run whose bucket took almost twice as long for a PUT.

## The other passing cells

The short-history cell preserved every acknowledged ledger entry and
every answered flush. Its 14 starts after a kill or incomplete stop took
no lease before the previous lease expired; the earliest was 15.6 s after
its last write, against a 15 s gate. It used early reads during takeover.

The node-and-witness cell deliberately exceeds the protection of a
peer-held acknowledgement by losing both holders before the bucket has
the write. Eight of its twelve valid rounds lost an acknowledged write;
that is the expected failure mode being measured. All four return rounds
lost none. [pairs.csv](pairs.csv) retains the individual rounds, including
the three void attempts which were replaced. Do not count those void
attempts as passing coverage.

The six hanging-upload rounds lost no acknowledged write. They exercised
34 cases of an actor giving up its hold. Across the rounds, 1,057
acknowledged writes were held only by a peer at the checked moment. The slowest subsequent answer
among those rounds took 37.061 s.

## Startup coverage remains incomplete

The startup cell's data-preservation and lease-ordering gates passed,
and all 165 recorded calls to nodes after readiness were answered.
However, **zero of its three requested stops met the complete-stop
criterion; at least two were required**. Its overall verdict is VOID,
not PASS. It therefore does not establish the planned coverage for a
quick restart after a complete shutdown.

All three processes exited normally. Of their six app leases, only two
recorded a complete stop; no machine had both apps complete. The
checker requires both, so a successful process exit alone is insufficient.

The recorded incomplete stops are not evidence that an acknowledged
write was lost. The logs do not isolate every operation that prevented
completion. A future run
must achieve the missing coverage; the gate was not weakened to accept
this one.

### Why stops were not complete

**Partly a fault of 0.21.0 to 0.25.0, found with this run. 0.26.0 mends it.** Each start
sends the bucket a DELETE that it must refuse, to learn whether it honours `If-Match`. That
refusal was counted as a request that may still land, for 40 s. So a stop within 40 s of a start
was never complete, and the next start waited for the earlier lease, about 15 s. No write
is at risk by it.

All stops of a node in the five cells of this run, and in both runs of the cell of a node
and its witness of [0.19.0](../2026-12-25-v0.19.0-kill-test/README.md):

| | Complete | Not complete |
| --- | ---: | ---: |
| 0.19.0, within 40 s of the start | 69 | 0 |
| **0.25.0, within 40 s of the start** | **0** | **27** |
| 0.25.0, later, no lost answer in the log | 49 | 4 |
| 0.25.0, later, the bucket had lost an answer | 0 | 11 |

The published 0.25.0 did the same on one idle node on a workstation, and with the fault
mended its stop was complete.

**The three stops of the startup cell came minutes after a start,** so that request is not
their reason. On c the bucket had lost the answers to releases of actors: what got no
answer may still land, and the next start waits by design. On a and b one of the two apps was
not complete, and the log names no cause. It may be the same count, for another delete that was
refused. We did not show that.

## What went wrong on our side

- **Old tenures began 3 minutes later than the cell beside it.** The two were started in the
  same second as a chain of their own, and both wanted to set up the watch over the servers.
  One gave up, before any node, load or kill of it. The script was called again, and the
  cell ran in full beside the rounds of a node and its witness, as planned. Neither those
  rounds nor a gate or a tool was touched.
- **The upload log of one machine is missing for the round that tried the tools.** That
  relay had held nothing, so there was no file. The six rounds that count have all three.

## Not covered

Machines that lose power (the processes were killed, the servers ran on), a network cut
between nodes, a bucket that is slow or refuses on purpose rather than by chance, buckets
other than this one, and operator commands during faults, but for `accept-loss` in the
rounds of a node and its witness. The upgrade was tried one way only: from 0.24.0, each
node killed and not stopped. And what the startup cell was for: a quick restart after a
complete stop.
