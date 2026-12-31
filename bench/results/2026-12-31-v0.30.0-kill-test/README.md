# The kill test of 0.30.0

Nodes on three servers and a real S3-compatible bucket, on 2026-12-31, with the published
0.30.0. **All seven cells passed.** Two of them
were judged a second time and one was run a second time, because of [two faults of our scripts](#what-our-scripts-did-wrong).
The [plan](../../kill/PLAN.md) says what each cell is for. The [gates](gates.md) were committed before the first cell and did
not change. Two smaller cells that they name have [no result](#not-covered).

| Cell | What ran | Result |
| --- | --- | --- |
| Many deaths | Two hours, 39 SIGKILLs, upgrade from 0.29.0 under load | PASS ([verdict](verdict-many.txt)), by this run's own lines |
| Apps that begin with this version | 38 minutes, 12 SIGKILLs; one plain and one encrypted app with jobs, files and limits | PASS ([verdict](verdict-apps.txt)), by this run's own lines |
| A node and its witness | 12 rounds, four of each ending | PASS ([verdict](verdict-pairs.txt)), the second run |
| Uploads that hang, and what a read said | Six rounds and four | PASS ([verdict](verdict-hung.txt)) |
| Starts | Six stops, three SIGKILLs | PASS ([verdict](verdict-starts.txt)) |
| Six nodes, two on each server | One node killed, then both of one server at once | PASS ([verdict](verdict-six.txt)) |
| Old tenures, short history | 115 minutes, six SIGKILLs, 300 s of history | PASS ([verdict](verdict-short.txt)) |
| Beside it, new: copies that nobody uses | 60 actors, left alone while the nodes die | **Not tried**, though the [verdict](verdict-unused.txt) says PASS: [see below](#old-tenures-short-history) |

[metrics.csv](metrics.csv) has the numbers of the verdicts, [soak.txt](soak.txt) those of the soak driver.

## What our scripts did wrong

Both faults are ours, not the product's.

**The clearing of the test before still ran when this one began.** It deletes only its own objects, but until about 10:04 UTC,
the first 24 minutes of *many deaths* and *apps*, the bucket served those deletes too. Times from those minutes are not clean.

**The folders of the test before were still on the servers.** In *many deaths* and *apps* the nodes and the drivers wrote on
at the end of its log files. The ids are the same in every run, so the judge looked for the last writes of 0.29.0's test in the bucket of
this one, and said FAIL: 74 writes missing in *apps*, for example. We cut each of the 42 mixed files where this run
begins, left out 400 readings of the old run's actors, and ran the same judge with the same arguments again. Those are the verdicts here.

- **A lost write cannot hide behind this.** Each cut file is the end of the whole one, byte for byte. The last line left out
  is from 01:43 UTC, the first one kept from 09:39, so every write that this run acknowledged is still asked for. Nothing old can stand in for a
  missing one either: the bucket prefixes were empty, each node began with a new data directory, and every
  reading that was judged was made in this run.
- **What it cannot repair** is the speed of the first 24 minutes.

*A node and its witness* is another matter: its nodes began with the data directories of the test before. It passed, but we do not
count it: it was run again with new ones, after all the others, and that run is the one on this page. The other four cells began with new folders.

## Many deaths

**896,175 acknowledged durable writes, none lost and none doubled:** 715,264 of the soak driver and
180,911 of the ledgers and the chat rooms beside it. No takeover read was stale and no alarm was missed.
Plain writes promise less: 1 of 240,363 in the ledgers was lost, and 2 of 511,741 of the soak driver, whose numbers later
writes were given again. Every one of the 138 actors in the bucket was opened by each node at the end.

**The upgrade went through under the load and the kills** ([log](upgrade.txt)). Both apps were finalized 11.5 minutes after the
start.

**What a read answered stands.** 12 actors were only read, 16,943 times over two hours, each time through the next node. No
answer ever changed.

**After a kill an actor answered again in 17.4 s** (median of 837 recoveries), a chat room in 18.4 s. [Our gates](gates.md)
expected no difference from the [test of 0.29.0](../2026-12-30-v0.29.0-kill-test/README.md), which ran the same cells beside
this one. In the middle there is none, but **the slow recoveries were slower and more** ([both side by side](pause.txt)):

| | 0.29.0 | 0.30.0 |
| --- | ---: | ---: |
| Ledgers, median and slowest | 17.6 s, 21.1 s | 17.4 s, 22.1 s |
| Rooms, median and slowest | 18.9 s, 21.6 s | 18.4 s, 22.7 s |
| Ledgers that took more than 20 s | 18 of 837 | 118 of 837 |
| Ledgers, difference by kill | | +0.21 s (95 %: −0.42 to +0.87) |

Six kills in a row, from 10:13 to 10:29 UTC, had a median of 19.8 to 21.9 s. Only one of the 37 kills counted in 0.29.0's test
was as slow. That was after the clearing had ended. **What took longer was reading the actor from the bucket:** in the lives of
the nodes that cover those minutes a restore took 2.6 s in the mean, against 1.3 s in the same part of 0.29.0's test, on all three
servers alike. Before it both versions took 0.5 s, and at the end 2.0 s and 1.8 s, 0.30.0 with 29 % more objects in the
bucket by then ([the parts](pause.txt)). It came and went while the version and the two-hour load stayed
(the cell beside it changed at 10:21, in the middle), which speaks for something outside, such as the bucket. But the mean of all the nodes' reads rose far less than that of the restores,
and we did not run the two versions by turns as we did last time: **the cause is open.** About 14 of these seconds are the lease of the dead node,
which has to run out first.

**Two more things were slower than in that test.** A write of the strict ledgers took 75 ms in the median (68 before) and
2.2 s at the 99th percentile (1.6 before), and the slowest restore 8.7 s (7.1 before). The soak driver's writes were
faster: 55 ms in the median (59 before).

## Six nodes, two on each server

- **94,524 acknowledged writes in three modes, none lost or doubled,** through each of the six nodes and from the bucket alone.
- **The actors of the first dead node went to four of the five others.**
- **One actor had its owner and its witness on the server that died.** Nobody answered for it until a node that knew its last
  writes was back: its longest write took 66 s, and nothing was missing. Every other write took 16 s at most.

## Apps that begin with this version

- **Writes:** 26,083 acknowledged in three write modes, none lost or doubled, through each node and from the bucket alone.
- **Files:** 1,640 files (874 MB), each whole.
- **Encryption:** 39,667 objects of the bucket were read. None had a text of the encrypted app. The same search
  found the plain app's text in its state, its runs and all 820 of its files.
- **Jobs:** 765 planned runs, each recorded once by its id. 10 were cut by a kill and delivered again. All 74 runs
  asked for by hand happened once, though each was asked for twice.
- **Missed dates:** 138 in the two apps, all at a kill and all counted. After an outage only the latest
  missed date of a job runs.
- **Limits:** 11 floods; 89,016 requests refused with 429, 9,655 let through, no node above the limit. The other app got no 429.

## A node and its witness

This cell loses both holders of a peer-held write before the bucket has it, which is more than that mode
protects from. **Seven of the eight rounds in which the second holder was gone, or came back too late, lost acknowledged writes:**
138 in all, of 102,817 acknowledged in the cell, none older than 1.9 s. Later writes were given 109 of their numbers again.
The four rounds in which the second holder came back in time lost none ([pairs.csv](pairs.csv)).

## Uploads that hang

The six rounds with hanging uploads lost nothing. 34 actors were given up by their node, 996 acknowledged writes
were at that moment held by a peer only, and the slowest answer took 8.9 s. In the four rounds `told`, all 64 answers to a read
stood though an upload of the dead node landed after them.

## Starts

Each node was stopped twice in a row. All three stops within 40 s of a start were complete, and five of the six in all. No
start after a complete stop waited for an old lease, and none after a kill or an incomplete stop took one before its 15 s
were over. None of the 212,510 acknowledged writes was lost.

## Old tenures, short history

Every node was killed twice, 15.5 minutes apart, so that most of what an actor had written since its node took it was
older than the 300 s that the bucket kept.

- **Writes:** 922,510 acknowledged in three write modes, none lost or doubled, through each node and from the bucket alone.
  The longest wait for an answer was 28.4 s.
- **Flushes:** all 122,402 answers of `flush` held. 605 more were cut by the kills and answered nothing.
- **Restores:** 1,456, none with more than 64 segments to replay. The slowest took 3.9 s; in the test of 0.29.0 it was 2.9 s.
- **The one clean stop** was not complete, as in that test: the node came back after 15.1 s, once its old lease had run out.
- **Every one of the 249 actors** was opened by each node at the end.

**Copies that nobody uses, new in this test.** A node of 0.30.0 removes the local copy of an actor that nobody used there for a
time, here one hour. 60 actors got five writes each and were then left alone. All 300 writes were there in each of five
readings: from the bucket twice and through each node.
**But no copy of these 60 was ever removed, so this part has no result** (corrected on 2026-12-31, after publication: this page
said PASS, and that at most eight of the 60 were tried). The nodes removed eight copies for want of use, and by their
logs all eight were of other actors. A new node removes only copies written after its removal began, about ten
minutes after its start, and our script wrote to the 60 in the first minute. The script now writes later, and calls the part void
unless the logs show at least 30 of the 60 removed.

## Not covered

**Paused owner and moving clock:** the gates name these two cells, on one workstation, and we have no run of them with 0.30.0.

Encrypting the files of an existing app (`state seal --files`): it waits
for an hour twice, so with kills it needs a cell of its own. Machines that lose power (the processes were killed, the servers
ran on), a network cut between nodes, a bucket that is slow or refuses on purpose, other buckets, and a rollback. The
upgrade was tried one way: from 0.29.0, each node killed and not stopped. In every cell but one no node came to look at the
sleeping actors, so whether one of them had a failed restore was asked in old tenures alone: none had.
