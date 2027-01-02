# The kill test of 0.33.0

Nodes on three servers and a real S3-compatible bucket, on 2027-01-02, with the release candidate of 0.33.0. **Every cell passed:** no write was lost that
WasmKeep had promised to keep. The [plan](../../kill/PLAN.md) says what each cell is for. The [gates](gates.md) were committed before the first cell and did not change.

| Cell | What ran | Result |
| --- | --- | --- |
| Many deaths | Two hours, 39 SIGKILLs, upgrade from 0.32.1 under load | PASS ([verdict](verdict-many.txt)) |
| Apps that begin with this version | 38 minutes, 12 SIGKILLs; one plain and one encrypted app with jobs, files and limits | PASS ([verdict](verdict-apps.txt)) |
| Uploads that hang, and what a read said | Six rounds and four | PASS ([verdict](verdict-hung.txt)) |
| Starts | Six stops, three SIGKILLs | PASS ([verdict](verdict-starts.txt)) |
| Six nodes, two on each server | One node killed, then both of one server at once | PASS ([verdict](verdict-six.txt)) |
| Old tenures, short history | 115 minutes, six SIGKILLs, 300 s of history | PASS ([verdict](verdict-short.txt)) |
| Beside it: copies that nobody uses | 60 actors, left alone while the nodes die | PASS ([verdict](verdict-unused.txt)) |
| A node and its witness | 12 rounds, four of each ending, alone on the servers | PASS ([verdict](verdict-pairs.txt)) |

Gated answers had [a test of their own](../2027-01-02-gated-writes/README.md) on the same day, three times as long as before: 1,012,736
confirmed writes and 29 SIGKILLs, and none was lost.

[metrics.csv](metrics.csv) has the numbers of the verdicts, [soak.txt](soak.txt) those of the soak driver.

## Many deaths

**819,497 acknowledged durable writes, none lost and none doubled:** 639,244 of the soak driver and
180,253 of the ledgers and the chat rooms beside it. No takeover read was stale and no alarm was missed.
Plain writes promise less: 3 of 239,617 in the ledgers were lost, and 1 of 451,290 of the soak driver.
Every one of the 138 actors in the bucket was opened by each node at the end.

**The upgrade went through under the load and the kills** ([log](upgrade.txt)). Both apps were finalized 11.5 minutes after the
start.

**What a read answered stands.** 12 actors were only read, 16,942 times over two hours, each time through the next node. No
answer ever changed.

**After a kill an actor answered again in 18.3 s** (median), a chat room in 19.6 s. About 14 of these seconds are the lease of
the dead node, which has to run out first. The median is longer than in the [test of 0.32.0](../2027-01-01-v0.32.0-kill-test/README.md), the
slowest actor is faster ([both side by side](pause.txt)):

| | 0.32.0 | 0.33.0 |
| --- | ---: | ---: |
| Ledgers, median and slowest | 17.4 s, 26.6 s | 18.3 s, 22.4 s |
| Rooms, median and slowest | 17.8 s, 25.8 s | 19.6 s, 22.8 s |

**Restores took longer in the second half, and most of it is listing the bucket.** Until the 18th kill 0.33.0 restored faster than 0.32.0, from
then on about twice as slowly. Most of it is one step, the listing of the actor's files in the bucket. Its code is the same in both versions,
and both sent as many requests of each kind, within a few percent:

| Mean | 0.32.0, kills 1 to 18 | 0.33.0, kills 1 to 18 | 0.32.0, kills 19 to 39 | 0.33.0, kills 19 to 39 |
| --- | ---: | ---: | ---: | ---: |
| A save (`PUT`) | 85 ms | 79 ms | 68 ms | 87 ms |
| A delete | 116 ms | 98 ms | 19 ms | 26 ms |
| A read of a restore | 65 ms | 41 ms | 57 ms | 85 ms |
| The listing of a restore | 802 ms | 596 ms | 1.19 s | 2.24 s |
| A whole restore | 1.34 s | 891 ms | 1.67 s | 3.19 s |

After two hours an actor here has about 5,000 files in the bucket, six pages of a listing, one after the other. We listed the same files again after
the test, from one server and with no node running: 24 actors at once took 2.4 to 2.6 s each in the median. So the time is not the program's. A probe that
lists one page of 1,000 files all the time was not slower in the second half, so a long history is what costs. With 300 s of history, in *old tenures*, a whole
restore took 0.4 s in the mean.

That the same listings were quicker on the day before, we cannot explain. The day was slower for 0.32.0 too: under the load of *gated answers* its
busy ledgers wrote 39 times a second, and 67 to 70 times the day before.

A write of the strict ledgers took 88 ms in the median and 2.0 s at the 99th percentile. The slowest restore took 10.2 s.

## Uploads that hang, and what a read said

The cell in which one round of 0.32.0 failed. **All ten rounds passed.** The bucket stops answering one node, and then the node that holds its
latest writes is killed. 34 actors were given up by their node, 1,234 acknowledged writes were at that moment held by a peer only, and every
actor took writes again while that second node was away. The slowest answer took 9.6 s. In the four rounds `told`, all 64 answers
to a read stood though an upload of the dead node landed after them.

## Six nodes, two on each server

- **94,560 acknowledged writes in three modes, none lost or doubled,** through each of the six nodes and from the bucket alone.
- **When a server died with both its nodes,** some actors had their owner and their witness on it. Nobody answered for them until a
  node that knew their last writes was back: the longest write took 66 s, and nothing was missing. In the two modes
  without a witness every actor took writes again within 15.5 s.

## Apps that begin with this version

- **Writes:** 26,101 acknowledged in three write modes, none lost or doubled, through each node and from the bucket alone.
- **Files:** 1,636 files, each whole.
- **Encryption:** 39,467 objects of the bucket were read. None had a text of the encrypted app. The same search
  found the plain app's text in its state, its runs and all 818 of its files.
- **Jobs:** 755 planned runs, each recorded once by its id. 13 deliveries were cut by a kill and made again. All 74 runs
  asked for by hand happened once, though each was asked for twice.
- **Missed dates:** 157 in the two apps, all at a kill and all counted. After an outage only the latest
  missed date of a job runs.
- **Limits:** 11 floods; 89,871 requests refused with 429, 9,653 let through, no node above the limit. The other app got no 429.

## Starts

Each node was stopped twice in a row. Four of the six stops were complete, among them all three within 40 s of a start. No
start after a complete stop waited for an old lease, and none after a kill or an incomplete stop took one before its 15 s
were over. None of the 212,295 acknowledged writes was lost.

## Old tenures, short history

Every node was killed twice, so that most of what an actor had written since its node took it was
older than the 300 s that the bucket kept.

- **Writes:** 922,859 acknowledged in three write modes, none lost or doubled, through each node and from the bucket alone.
- **Flushes:** all 122,613 answers of `flush` held. 623 more were cut by the kills and answered nothing.
- **Restores:** 1,474, the slowest 4.3 s. None replayed more than 64 segments.
- **Every one of the 249 actors** was opened by each node at the end.

**Copies that nobody uses.** A node removes the local copy of an actor that nobody used there for a time, here one hour. 60 actors
got five writes each and were then left alone. By the nodes' logs the copies of all 60 were removed. All 300 writes were there in
each of five readings: from the bucket twice and through each node.

## A node and its witness

This cell loses both holders of a peer-held write before the bucket has it, which is more than that mode
protects from. **All eight rounds in which the second holder was gone, or came back too late, lost acknowledged writes:**
361 in all, of 102,644 acknowledged in the cell. The four rounds in which the second holder came back in time lost none
([pairs.csv](pairs.csv)). Later writes were given 256 of the lost numbers again.

**The number swings from run to run.** With the servers to itself, as here, the cell gave:

| Version | Peer-held writes confirmed before the kills | Lost |
| --- | ---: | ---: |
| 0.29.0 | 67,682 | 384 |
| 0.30.0 | 70,015 | 138 |
| 0.32.0 | 70,534 | 86 |
| 0.33.0 | 69,584 | 361 |

What is lost is what the bucket does not have yet, so slow uploads cost more. In the second half of this cell, in which 280 of the 361 were
lost, a save from one of the three servers took 219 ms in the median, and 19 ms in the test of 0.32.0.

**The limit held:** an actor confirms no new write while its oldest waiting one is more than 2 s old, so it can lose what it wrote
within 2 s at most. The widest loss here was 1.9 s.

## Paused owner and moving clock

Two cells that run [on one workstation](../../kill/README.md#paused-owners-and-moving-clocks), three nodes and a simulated bucket, on the same day
with the same version. Both passed: none of the 518 and 1,289 acknowledged writes was lost or doubled.

- **Paused owner:** the node that owns the actors is stopped four times, for 4 to 32 s, and then goes on.
- **Moving clock:** in eight rounds the clock of that node jumps, runs at another speed, or is set back. Its alarm rang once each time.

## Not covered

Encrypting the files of an existing app. Changing a class's mode under load: the release's own tests do that. Machines that lose
power (the processes were killed, the servers ran on), a network cut between nodes, a bucket that is slow or refuses on purpose (but for
[gated answers](../2027-01-02-gated-writes/README.md)), other buckets, and a rollback. The upgrade was tried one way: from 0.32.1, each node killed and not stopped.
