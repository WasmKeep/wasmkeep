# The five kill-test cells on 0.25.0

Three nodes on three servers and a real S3-compatible bucket, on
2026-12-28, using the published 0.25.0 binary. **Four cells passed;
the startup cell was inconclusive.** This is not five passing cells.
The [plan](../../kill/PLAN.md) defines the failure modes and their gates.

| Cell | Completed coverage | Result |
| --- | --- | --- |
| Many deaths | Two hours, 39 SIGKILLs, upgrade from 0.24.0 under load | PASS |
| Old tenures, short history | 115 minutes, six SIGKILLs, seven actions, 300 s history retention | PASS |
| A node and its witness | Four valid rounds each of return, permanent loss and late return; three additional void rounds retained | PASS |
| Uploads that hang | Six valid rounds | PASS |
| Starts | Three requested stops and three SIGKILLs; no stop met the complete-stop coverage requirement | **VOID** |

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
upgraded and finalized while the load and kills continued.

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
