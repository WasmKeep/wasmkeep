# Kill test of 0.18.2

**Passed**, on 2026-12-24, by the [gates](gates.md) committed before the first
run: three nodes on three servers and a real bucket, 7,202 s, 39 nodes killed
with SIGKILL, and none of the acknowledged durable writes lost or doubled.
What it means, beside 0.4.2 and 0.6.0, and what it does not cover, is in
[the benchmarks](../../../docs/about/benchmarks.md#two-hours-on-0182-killing-a-node-every-three-minutes).
The harness is in [`bench/kill`](../../kill/README.md).

| Run | Kills | Verdict | Files |
| --- | --- | --- | --- |
| Tampered, 6 min | 1 | **FAIL, as it must** | [verdict](verdict-tampered.txt) |
| Smoke, 10 min | 3 | PASS | [verdict](verdict-smoke.txt), [numbers](smoke-10min.csv) |
| The run, 2 h | 39 | **PASS** | [verdict](verdict-2h.txt), [numbers](../2026-12-24-b5cccf0-soak-ovh-bhs-3vps-2h-0.18.2.csv), [per kill](per-kill-2h.csv) |

Each ran once, in this order, on a new prefix of the bucket. No run was
repeated or thrown away.

## Durable writes looked for

| | Acknowledged | Lost | Doubled |
| --- | --- | --- | --- |
| Counters (`t`, strict; the clients' writes, without the probes after a kill) | 690,350 | 0 | 0 |
| Ledger, strict | 33,759 | 0 | 0 |
| Ledger, batched class | 33,820 | 0 | 0 |
| Ledger, `peer-held` | 33,990 | 0 | 0 |
| WebSocket rooms | 76,882 | 0 | 0 |

A counter's increments are alike: a write that was applied but never
acknowledged could hide one that was acknowledged and lost. The ledgers and the
rooms close that hole, since each of their writes carries an id.

## The checks can fail

In the six-minute run one actor each of `t`, `ledger`, `ledgerh` and `room` was
restored to 20 s before while the load went on (`bench/kill/tamper.sh`). The
verdict names those four actors and no other: 47 increments, 13, 3 and 103 ids
missing. After the nodes had stopped, the newest object of the history of one
more ledger was deleted, and one byte changed in that of another; the bucket was
read again and both were reported: one id missing, one actor unreadable.

`cluster verify --deep` did **not** report those last two. With the default
ownership records nothing in the bucket says that a newer segment once existed,
and the changed object was one that a later snapshot had replaced, which a
restore no longer reads. A byte changed in a snapshot that is read was reported.
So a clean `verify` says that every actor can be restored, not that nothing is
missing; the ids say that.

## Changes to the harness after the gates

The gates did not change. `tamper.sh`, which the gates announce, was committed
after them, and a unit test was added to `ledgerload`.
