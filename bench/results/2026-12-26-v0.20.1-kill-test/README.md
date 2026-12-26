# A short kill test of 0.20.1: one cell

Three nodes on three servers and a real bucket, on 2026-12-26, with the published
0.20.1. **One cell of the kill test was run, many deaths, and it passed. Four others were
not run,** so this is not the kill test that [the plan](../../kill/PLAN.md) asks of a minor
release. The last version that had all of its cells is
[0.19.0](../2026-12-25-v0.19.0-kill-test/README.md), where not every run passed.

| Cell | SIGKILLs | Durable writes acknowledged | Lost | Verdict |
| --- | --- | --- | --- | --- |
| The relay's trial, one round (does not count) | 1 | | 0 | [passed](verdict-trial.txt) |
| Many deaths, 2 h | 39 | 647,561 | 0 | **PASS** ([verdict](verdict-many.txt)) |
| Old tenures, short history | | | | **not run** |
| A node and its witness, 12 rounds | | | | **not run** |
| Uploads that hang, 6 rounds | | | | **not run**, but for the trial |
| Starts, short | | | | **not run** |

The [gates](gates.md) were committed before the first cell and name all of these. The test
was shortened to save time while many deaths ran, before its result was known, and not
because of anything seen in it. No gate was changed.

## What was run

- **Many deaths.** For two hours a node was killed with SIGKILL every 180 s, each in turn,
  under load in all three write modes, with alarms and rooms. No acknowledged durable write
  was lost and none was there twice, read through each node and from the bucket alone.
  Every actor answered again: the longest that an actor with writes went without an
  acknowledgement was 24 s, where the gate allows 120 s. The first write after a kill was
  acknowledged after 16.4 s in the median for strict, 16.5 s for batched and 15.8 s for
  `peer-held` actors, and after 20.3 s at the most; in a room, after 19.6 and 23.5 s.
- Of 3,661 restores one replayed more than 64 segments, 65 of them. The slowest took 7.2 s.
- Plain writes promise nothing. 13 of 236,102 acknowledged ones were lost, all in the batched
  class, and none was doubled.
- **The relay's trial.** One round in which the uploads of one node hang and the witness of
  its actors is killed. It was there to try the tool with this bucket. The node gave up 5
  actors with 170 acknowledged writes that the bucket lacked, and each answered with all of
  them, the slowest after 12.3 s. One round is no result about this: the gates ask for six.

## What this does not say

Nothing here is about 0.20.1 in what the four other cells look for:

- actors held for longer than their history is kept, though restores and records
  changed in 0.20;
- what is lost when a node and its witness die together;
- hanging uploads, over more than one round, though what a node keeps of them is new in 0.20;
- whether a start waits when it must, and only then.

The plan's upgrade under load is in no cell yet. What the test of 0.19.0
[did not cover](../2026-12-25-v0.19.0-kill-test/README.md#not-covered) is not covered here
either.
