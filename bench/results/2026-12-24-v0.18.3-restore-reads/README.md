# Why a restore's reads get slower: the answer

**They do not. After a node dies, the node that takes over stalls before it reads,
and the stall grows with the length of the histories. It is our node, not the
bucket, the link, the CPU limit or the queue for read slots.**

Measured on the published 0.18.4 binary, on 2026-12-24, by the [plan](gates.md)
written before the runs: four cells of 50 minutes and 15 kills each, three servers,
one real bucket.

## What was found

The number that had risen, the mean time of a restore's read, mixes two things. In
the seconds when a node reads in bulk (100 reads a second or more), a read takes
the same time at the first kill as at the last, in every cell:

| One read of a restore, in busy seconds (median) | kills 1 to 4 | 5 to 10 | 11 to 15 |
| --- | --- | --- | --- |
| A1, history kept an hour | 30 ms | 33 ms | 36 ms |
| A2, the same | 35 ms | 37 ms | 35 ms |
| D, the same | 32 ms | 32 ms | 33 ms |
| B, history kept 5 minutes | 29 ms | 29 ms | 25 ms |

What grows is a stall before them: from the first restore of a takeover to the first
second with 150 reads. In it few reads get through, and those take long: 0.15 to
0.84 s each on average from the fifth kill on. Those few pull the mean up.

| The stall (median / worst) | kills 1 to 4 | 5 to 10 | 11 to 15 |
| --- | --- | --- | --- |
| A1 | 1.2 / 2.7 s | 5.7 / 8.3 s | 2.3 / 5.2 s |
| A2 | 1.3 / 2.9 s | 3.1 / 4.6 s | 6.0 / 7.4 s |
| D | 1.4 / 3.0 s | 3.2 / 5.6 s | 4.6 / 6.3 s |
| B | 1.2 / 3.3 s | 1.1 / 3.6 s | 1.0 / 1.8 s |

**Who stalls.** In D another process on the same machine, with the node's own bucket
client, read 24 objects at a time that nobody had read before, of the same actors, in
the very seconds of the stalls:

| In the stalls of cell D | Reads | Time of one |
| --- | --- | --- |
| the other process | 28,374 | 16 ms median, 46 ms at p90, 183 ms at p99 |
| the node | 3,031 | 377 ms on average |

- **Not the bucket, nor the link:** they served the other process as fast in the
  stalls as between the kills (16 ms, 44 ms at p90). At the first four kills it was
  slower in the stall, 35 to 128 ms at the median, when the stall was still short;
  from the fifth on, when it was long, it was not. Plain `curl` got 12 to 15 ms
  throughout, straight or through a relay.
- **Not the CPU limit:** never reached, in any second of any cell. In the stalls
  looked at the node used 0.1 to 0.5 of a core.
- **Not the queue for the 32 read slots:** the time of a read starts after it.

**What it waits for: partly the listing.** A restore lists the whole history of its
actor, page after page, before it reads the first object. Outside any node, listing
40 of A2's histories at once took 1.8 and 2.2 s for one actor at the median, in two
tries, and 2.4 and 3.1 s at worst (5 to 6 pages, a page 0.24 to 0.28 s); for B's, one
page each, 0.2 s. So an hour of history costs a takeover some 2 to 3 s by itself. The
stall is about twice that. **What
the node waits for in the rest was not found**: it is idle, not busy.

## By the plan's own rules

The verdict fixed in advance compares kills 2 to 4 with the last five, by the mean
over 26 seconds.

| Cell | Early | Late | Verdict | Row of the table |
| --- | --- | --- | --- | --- |
| A1 | 42.7 ms | 48.2 ms | not slower | nothing to name |
| B | 31.8 ms | 30.1 ms | not slower | nothing to name |
| A2 | 42.9 ms | 82.5 ms | **slower** | **the node itself** |
| D (exploration) | 46.5 ms | 64.3 ms | not slower | nothing to name |

A1 and A2 disagree, and for that case the plan says that B proves nothing. That
stands: what is said above about the stall and the length of the history was seen
**after** the runs, by looking second by second, and is not a test that was fixed
beforehand. It rests on three cells with an hour of history against one with five
minutes. A1's own course (126 ms at the tenth kill, half of it at the eleventh) is not
explained.

## What it means

- A failover under this load costs 15 s until the dead node is given up, then the
  stall, then the reads. The stall is the part that grew from 16 to 22 s in the
  [run on 0.18.2](../../../docs/about/benchmarks.md#two-hours-on-0182-killing-a-node-every-three-minutes).
- A shorter `--history-retention-secs` shortens it, at the price of a shorter way
  back. **Not on 0.18.4 with a `peer-held` class:** see below.
- Listing only from the newest snapshot on, or reading while the listing goes on,
  would take the known part away.

## Found on the way: actors that no node serves

In cell B two `peer-held` actors were refused by every node for good after their node
died, with every write safe in the bucket. The ownership record written in the middle
of their tenure asked for a position whose objects the history collection had since
removed. `cluster verify --deep` called them whole. The other cells could not show it:
their history was kept longer than any tenure lasted. [Verdict](b-verdict.txt).

Made again on purpose on 0.18.4: 12 actors of each write mode, a retention of 300 s,
one node killed after 5.5 minutes and back a minute later, another killed after 11.5.
Three `peer-held` actors on the second node were refused by all three nodes from then
on: those of which the listing just before the kill showed that the start of their
history had been collected, down to the position their record asked for. The 33 others
answered with every acknowledged write. Two of the three had taken a snapshot when
their witness was away. The third had not: its witness was there all the time, and it
took one snapshot at a moment that happened to suit. So this needs no fault before the
owner's death.
`wasmkeep actor accept-loss` on one of the three brought it back in 17 s with all 690
of its acknowledged writes: here it gives up nothing, in spite of its name. In a
first attempt, without the first kill, nothing had been collected and no actor was
stuck.

## Found on the way: `peer-held` actors that hardly ever take a snapshot

An actor is meant to take a snapshot every 64 segments, so that a restore replays
fewer than that. In the four cells no strict or batched ledger replayed more than 64,
in 1,496 restores. Of 710 restores of `peer-held` ones 571 did, up to 1,140 segments: under steady writes such an actor always has a segment on its way to the
bucket right after a write, and a snapshot waits for a moment without one. Until then
its history is not collected either.

## Not shown

What the node waits for in the rest of the stall. Whether it is the same with larger
actors, fewer of them, another bucket or another machine. How the restores of 0.19,
which start to read earlier, behave. The load generator ran on one of the servers, so
only the two others are judged. The test nodes ran beside a small live service with
two apps.

Per kill: [A1](a1.csv), [B](b.csv), [A2](a2.csv), [D](d.csv); the summaries:
[A1](a1.txt), [B](b.txt), [A2](a2.txt), [D](d.txt); the stalls: [stalls.txt](stalls.txt).
