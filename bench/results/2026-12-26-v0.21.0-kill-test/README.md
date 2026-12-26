# A short kill test of 0.21.0: one cell, with an upgrade in it

Three nodes on three servers and a real bucket, on 2026-12-26, with the published
0.21.0. **One cell of the kill test was run, many deaths, and it passed. The other four
were not run,** so this is not the kill test that [the plan](../../kill/PLAN.md) asks of a
minor release. The last version that had all of its cells is
[0.19.0](../2026-12-25-v0.19.0-kill-test/README.md), where not every run passed.

New is an upgrade under the load: the nodes began with the published 0.20.2.

| Cell | SIGKILLs | Durable writes acknowledged | Lost | Verdict |
| --- | --- | --- | --- | --- |
| The relay's trial, one round (does not count) | 1 | | 0 | [passed](verdict-trial.txt) |
| Many deaths, 2 h, with an upgrade from 0.20.2 | 39 | 603,721 | 0 | **PASS** ([verdict](verdict-many.txt)) |
| Old tenures, short history | | | | **not run** |
| A node and its witness | | | | **not run** |
| Uploads that hang | | | | **not run**, but for the trial |
| Starts | | | | **not run** |

The [gates](gates.md) were committed before the first cell, and none was changed.

## The upgrade

All times are UTC, and the load and the kills went on ([log](upgrade.txt)):

| | |
| --- | --- |
| 19:17:21 | the cell starts, all three nodes on 0.20.2, both apps finalized at 0.20 |
| 19:21:59 | a is back as 0.21.0, 77 s after its death |
| 19:24:58 | b is back as 0.21.0 |
| 19:26:42 | c, the last on 0.20.2, is killed: the two versions had run together for 4 min 43 s |
| 19:27:58 | c is back as 0.21.0 |
| 19:28:25 and 19:28:53 | both apps finalized at 0.21 |

Nothing acknowledged in that time was lost: the gates cover the whole two hours. It shows
one way only: from 0.20.2, each node killed and not stopped, and each once in the mixed
time.

## The two hours

- No acknowledged durable write was lost and none was there twice, read through each node and from
  the bucket alone. `cluster verify --deep` found nothing.
- Every actor answered again: the longest that an actor with writes went without an
  acknowledgement was 24 s, where the gate allows 120 s. The first write after a kill was
  acknowledged after 16.6 to 16.7 s in the median in the three write modes, and after 20.0 s
  at the most; in a room, after 19.5 and 23.6 s.
- Of 3,621 restores none replayed more than 64 segments. The slowest took 8.7 s.
- Plain writes promise nothing. 23 of 235,095 acknowledged ones were lost, 22 of them in the
  batched class, and none was doubled.
- Fewer durable writes were acknowledged than in the same cell of
  [0.20.1](../2026-12-26-v0.20.1-kill-test/README.md) (647,561). Eight clients of the harness send each their
  next write after the answer, whose median took 69 ms and not 67. That does not explain
  all of it, and we did not look further: this cell does not measure speed.
- The relay's trial: a node whose uploads hung gave up 5 actors with 164 acknowledged writes
  that the bucket lacked, and each answered with all of them, the slowest after 21.2 s.

## What this does not say

Nothing here is about 0.21.0 in what the four other cells look for: actors held for longer
than their history is kept, what is lost when a node and its witness die together, hanging
uploads over more than one round, and whether a start waits when it must. What the test of
0.19.0 [did not cover](../2026-12-25-v0.19.0-kill-test/README.md#not-covered) is not covered
here either, but for the upgrade.
