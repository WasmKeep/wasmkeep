# A short kill test of 0.23.1: one cell, with an upgrade in it

Three nodes on three servers and a real bucket, on 2026-12-27, with the published
0.23.1. **One cell of the kill test was run, many deaths, and it passed. The other four
were not run,** so this is not the kill test that [the plan](../../kill/PLAN.md) asks of a
minor release. The last version that had all of its cells is
[0.19.0](../2026-12-25-v0.19.0-kill-test/README.md), where not every run passed.

As for [0.21.0](../2026-12-26-v0.21.0-kill-test/README.md), the nodes were upgraded under
the load: they began with the published 0.22.0.

| Cell | SIGKILLs | Durable writes acknowledged | Lost | Verdict |
| --- | --- | --- | --- | --- |
| The relay's trial, one round (does not count) | 1 | | 0 | [passed](verdict-trial.txt) |
| Many deaths, 2 h, with an upgrade from 0.22.0 | 39 | 424,630 | 0 | **PASS** ([verdict](verdict-many.txt)) |
| Old tenures, short history | | | | **not run** |
| A node and its witness | | | | **not run** |
| Uploads that hang | | | | **not run**, but for the trial |
| Starts | | | | **not run** |

The [gates](gates.md) were committed before the first cell, and none was changed.

## The upgrade

All times are UTC, and the load and the kills went on. A node is started 75 s after its death
([log](upgrade.txt)):

| | |
| --- | --- |
| 18:24:19 | the cell starts, all three nodes on 0.22.0, both apps finalized at 0.22 |
| 18:27:40 | a is killed, and seen back as 0.23.1 at 18:29:00 |
| 18:30:40 | b is killed, and seen back as 0.23.1 at 18:32:00 |
| 18:33:40 | c, the last on 0.22.0, is killed: the two versions had run together for almost 5 minutes |
| 18:35:00 | c is seen back as 0.23.1 |
| 18:35:31 and 18:35:57 | both apps finalized at 0.23 |

Nothing acknowledged in that time was lost: the gates cover the whole two hours. It shows
one way only: from 0.22.0, each node killed and not stopped, and each once in the mixed
time.

## The two hours

- No acknowledged durable write was lost and none was there twice, read through each node and from
  the bucket alone. `cluster verify --deep` found nothing.
- Every actor answered again: the longest that an actor with writes went without an
  acknowledgement was 28 s, where the gate allows 120 s. The first write after a kill was
  acknowledged after 16.6 to 18.2 s in the median in the three write modes, and after 22.6 s
  at the most; in a room, after 21.4 and 28.1 s.
- **Eight of 3,672 restores replayed more than 64 segments,** the most 86. The gate allows
  128. All eight were of three `peer-held` actors; in the test of 0.21.0 there was none. A
  snapshot is due every 64 segments, and a bucket that is slower than the writes delays it
  ([known limits](../../../docs/protocols/witnesses.md#known-limits)). We did not show that
  this was the reason here. The slowest restore took 10.6 s.
- Plain writes promise nothing. 58 of 214,097 acknowledged ones were lost, all of them in the
  batched class, and none was doubled.
- The relay's trial: a node whose uploads hung gave up 5 actors with 168 acknowledged writes
  that the bucket lacked, and each answered with all of them, the slowest after 40.0 s. It
  was 21.2 s in the test of 0.21.0.

## It was slower than the test of 0.21.0

30 % fewer durable writes were acknowledged (603,721 then). Each client sends its next write
after the answer, whose median took 111 ms and not 69. The bucket's answers to the nodes
took longer, for every kind of request:

| Mean of all requests that succeeded | 0.21.0, 2026-12-26 | 0.23.1, 2026-12-27 |
| --- | --- | --- |
| PUT | 111 ms | 203 ms |
| GET | 33 ms | 50 ms |
| DELETE | 26 ms | 43 ms |

**The bucket is the likely reason, and a part of the version is not excluded.**

- It was slower before any node ran 0.23.1: the first life of each node, on 0.22.0, had a mean
  PUT of 131 to 169 ms, where the same lives had 89 to 99 ms in the test of 0.21.0.
- For three minutes a ran 0.23.1 beside c on 0.22.0. Its mean PUT took 210 ms, and c's 173 ms:
  1.22 times as long. But a had just come back, and a node that has always compares so: in
  the 36 later windows, with 0.23.1 on both sides, the same ratio was 1.09 in the median,
  and 1.22 or more in 9 of them. For GET it was 1.15, where the later median was 0.90 and one
  window was as high.

One window tells little. This cell does not measure speed, and no run of both versions on
the same day was made.

## What this does not say

Nothing here is about 0.23.1 in what the four other cells look for: actors held for longer
than their history is kept, what is lost when a node and its witness die together, hanging
uploads over more than one round, and whether a start waits when it must. What the test of
0.19.0 [did not cover](../2026-12-25-v0.19.0-kill-test/README.md#not-covered) is not covered
here either, but for the upgrade.
