# The kill test of 0.31.0

Nodes on three servers and a real S3-compatible bucket, on 2026-12-31, with the published
0.31.0. **All eight cells passed.** Two of them are second runs, because we [stopped the first ones by
mistake](#what-we-did-wrong). The [plan](../../kill/PLAN.md) says what each cell is for. The [gates](gates.md) were
committed before the first cell and did not change.

| Cell | What ran | Result |
| --- | --- | --- |
| Gated answers, new | 40 minutes, nine SIGKILLs | PASS ([verdict](verdict-gated.txt)) |
| Many deaths | Two hours, 39 SIGKILLs, upgrade from 0.30.0 under load | PASS ([verdict](verdict-many.txt)), the second run |
| Apps that begin with this version | 38 minutes, 12 SIGKILLs; one plain and one encrypted app with jobs, files and limits | PASS ([verdict](verdict-apps.txt)) |
| A node and its witness | 12 rounds, four of each ending | PASS ([verdict](verdict-pairs.txt)), the second run |
| Uploads that hang, and what a read said | Six rounds and four | PASS ([verdict](verdict-hung.txt)) |
| Starts | Six stops, three SIGKILLs | PASS ([verdict](verdict-starts.txt)) |
| Six nodes, two on each server | One node killed, then both of one server at once | PASS ([verdict](verdict-six.txt)) |
| Old tenures, short history | 115 minutes, six SIGKILLs, 300 s of history | PASS ([verdict](verdict-short.txt)) |
| Beside it: copies that nobody uses | 60 actors, left alone while the nodes die | PASS ([verdict](verdict-unused.txt)) |

[metrics.csv](metrics.csv) has the numbers of the verdicts, [soak.txt](soak.txt) those of the soak driver.

## What we did wrong

After a restart of the computer that directs the test, we started its script again. The script then stopped the nodes of *many
deaths*, 109 minutes into its 120, and those that *a node and its witness* needed for one more round. Both cells are
void. They ran again from the start, with new folders and new prefixes in the bucket, and those runs are the ones on this page.
Nothing in the void runs pointed to a fault of WasmKeep.

## Gated answers

In a class with [`writes = "gated"`](../../../docs/build/what-saved-means.md#gated-writes) an actor goes on with the next event while
its answers wait for the bucket. This cell asks whether anybody is ever told of a write that is then lost.

- **608,344 acknowledged writes, and nothing that was told was lost, renumbered or doubled,** whether it was told in an answer, on
  a socket, to another actor or in a request to an outside server.
- **Each of the nine kills hit a node that held answers back,** 64 to 133 of them.
- **One upload carried 6.8 answers** on average.
- **After a kill every one of the 24 ledgers was read again within 17 to 23 s** ([each kill](gated.csv)). The longest request took 4.4 s.
  36,141 requests ended with an error, and the callers sent them again.

## Many deaths

**931,127 acknowledged durable writes, none lost and none doubled:** 749,225 of the soak driver and
181,902 of the ledgers and the chat rooms beside it. No takeover read was stale and no alarm was missed.
Plain writes promise less: 6 of 241,690 in the ledgers were lost, and 2 of 500,921 of the soak driver.
Every one of the 138 actors in the bucket was opened by each node at the end.

**The upgrade went through under the load and the kills** ([log](upgrade.txt)). Both apps were finalized 11.5 minutes after the
start.

**What a read answered stands.** 12 actors were only read, 16,952 times over two hours, each time through the next node. No
answer ever changed.

**After a kill an actor answered again in 16.4 s** (median), a chat room in 17.6 s. About 14 of these seconds are the lease of
the dead node, which has to run out first. All of it was a little shorter than in the [test of
0.30.0](../2026-12-31-v0.30.0-kill-test/README.md) ([both side by side](pause.txt)):

| | 0.30.0 | 0.31.0 |
| --- | ---: | ---: |
| Ledgers, median and slowest | 17.4 s, 22.1 s | 16.4 s, 20.9 s |
| Rooms, median and slowest | 18.4 s, 22.7 s | 17.6 s, 20.8 s |
| Ledgers, 90th percentile | 20.6 s | 17.7 s |

**We do not claim that 0.31.0 is faster.** It is one run of each, hours apart, and the test of 0.30.0 had a slow quarter of an hour
whose cause is open.

A write of the strict ledgers took 63 ms in the median and 1.5 s at the 99th percentile. The slowest restore took 5.8 s.

## Six nodes, two on each server

- **94,401 acknowledged writes in three modes, none lost or doubled,** through each of the six nodes and from the bucket alone.
- **When a server died with both its nodes,** some actors had their owner and their witness on it. Nobody answered for them until a
  node that knew their last writes was back: the longest write took 65 s, and nothing was missing. In the two modes
  without a witness every actor took writes again within 16.4 s.

## Apps that begin with this version

- **Writes:** 26,107 acknowledged in three write modes, none lost or doubled, through each node and from the bucket alone.
- **Files:** 1,638 files, each whole.
- **Encryption:** 39,720 objects of the bucket were read. None had a text of the encrypted app. The same search
  found the plain app's text in its state, its runs and all 820 of its files.
- **Jobs:** 782 planned runs, each recorded once by its id. 5 were cut by a kill and delivered again. All 74 runs
  asked for by hand happened once, though each was asked for twice.
- **Missed dates:** 135 in the two apps, all at a kill and all counted. After an outage only the latest
  missed date of a job runs.
- **Limits:** 11 floods; 89,564 requests refused with 429, 9,662 let through, no node above the limit. The other app got no 429.

## A node and its witness

This cell loses both holders of a peer-held write before the bucket has it, which is more than that mode
protects from. **All eight rounds in which the second holder was gone, or came back too late, lost acknowledged writes:**
459 in all, of 63,171 acknowledged in the cell. In six of them the oldest lost write was at most 1.7 s old, in the two others 4.1 s and
5.1 s. Later writes were given 388 of their numbers again. The four rounds in which the second holder came back in time lost none
([pairs.csv](pairs.csv)).

**Not to be compared with the 138 of 102,817** in the [test of 0.30.0](../2026-12-31-v0.30.0-kill-test/README.md#a-node-and-its-witness),
as this page did at first. That run had the three servers to itself. This one shared them, and their bucket, with *many deaths*. The
actors then wait for their uploads more often, confirm fewer writes, and have more of them waiting at a kill. The raw records
of three versions show the same difference each time:

| Version | Cell | Peer-held writes confirmed before the kills | Lost |
| --- | --- | --- | --- |
| 0.29.0 | alone | 67,682 | 384 |
| 0.30.0 | alone | 70,015 | 138 |
| 0.29.0 | beside *many deaths* | 22,298 | 922 |
| 0.30.0 | beside *many deaths* | 56,895 (13 rounds) | 626 |
| 0.31.0 | beside *many deaths* | 42,305 | 459 |

0.31.0 has not run this cell alone, so this does not show that it is as fast as 0.30.0 there. The two runs of 0.29.0 and 0.30.0 beside
*many deaths* are not the ones on their pages, which say that the cell was run twice.

**The limit held:** an actor confirms no new write while its oldest waiting one is more than 2 s old, so it can lose what it wrote
within 2 s at most. The widest loss here was 1.7 s. Writes that are older than 2 s at the kill, as in two of the rounds, are those
behind an upload that took long.

## Uploads that hang

The six rounds with hanging uploads lost nothing. 34 actors were given up by their node, 1,393 acknowledged writes
were at that moment held by a peer only, and the slowest answer took 6.5 s. In the four rounds `told`, all 64 answers to a read
stood though an upload of the dead node landed after them.

## Starts

Each node was stopped twice in a row. All three stops within 40 s of a start were complete, the three others were not. No
start after a complete stop waited for an old lease, and none after a kill or an incomplete stop took one before its 15 s
were over. None of the 211,991 acknowledged writes was lost.

## Old tenures, short history

Every node was killed twice, so that most of what an actor had written since its node took it was
older than the 300 s that the bucket kept.

- **Writes:** 921,658 acknowledged in three write modes, none lost or doubled, through each node and from the bucket alone.
- **Flushes:** all 118,644 answers of `flush` held. 596 more were cut by the kills and answered nothing.
- **Restores:** 1,449, the slowest 2.7 s. One replayed 65 segments, the others 64 at most.
- **Every one of the 249 actors** was opened by each node at the end.

**Copies that nobody uses.** A node removes the local copy of an actor that nobody used there for a time, here one hour. 60 actors
got five writes each and were then left alone. By the nodes' logs the copies of all 60 were removed. All 300 writes were there in
each of five readings: from the bucket twice and through each node. In the test of 0.30.0 this part had no result.

## Not covered

**Paused owner and moving clock:** two cells that run on one workstation. We have no run of them with 0.31.0.

Encrypting the files of an existing app. Machines that lose power (the processes were killed, the servers
ran on), a network cut between nodes, a bucket that is slow or refuses on purpose, other buckets, and a rollback. The
upgrade was tried one way: from 0.30.0, each node killed and not stopped.
