# The kill test of 0.32.0

Nodes on three servers and a real S3-compatible bucket, on 2027-01-01, with the published 0.32.0. **No cell lost a write that it
may not lose. One of the eight cells failed:** in one of its ten rounds, one actor stayed out of reach for almost eight minutes, until a
killed node came back. We found [the cause](#the-failure-an-actor-that-stayed-down), and 0.32.1 mends it: with the repair the cell passed. The
[plan](../../kill/PLAN.md) says what each cell is for. The [gates](gates.md) were committed before the first cell and did not change.

| Cell | What ran | Result |
| --- | --- | --- |
| Gated answers | 40 minutes, nine SIGKILLs | PASS ([verdict](verdict-gated.txt)) |
| Many deaths | Two hours, 39 SIGKILLs, upgrade from 0.31.1 under load | PASS ([verdict](verdict-many.txt)) |
| Apps that begin with this version | 38 minutes, 12 SIGKILLs; one plain and one encrypted app with jobs, files and limits | PASS ([verdict](verdict-apps.txt)) |
| Uploads that hang, and what a read said | Six rounds and four | **FAIL** in one round ([verdict](verdict-hung.txt)) |
| Starts | Six stops, three SIGKILLs | PASS ([verdict](verdict-starts.txt)) |
| Six nodes, two on each server | One node killed, then both of one server at once | PASS ([verdict](verdict-six.txt)) |
| Old tenures, short history | 115 minutes, six SIGKILLs, 300 s of history | PASS ([verdict](verdict-short.txt)) |
| Beside it: copies that nobody uses | 60 actors, left alone while the nodes die | PASS ([verdict](verdict-unused.txt)) |
| A node and its witness | 12 rounds, four of each ending, alone on the servers | PASS ([verdict](verdict-pairs.txt)) |

[metrics.csv](metrics.csv) has the numbers of the verdicts, [soak.txt](soak.txt) those of the soak driver.

## The failure: an actor that stayed down

In the cell *uploads that hang*, the bucket stops answering one node, and then the node that holds its latest writes is killed. Every
actor must take writes again while that second node is away.

In the first round all of them did but one. That one, of a [`peer-held`](../../../docs/build/what-saved-means.md) class, answered
`503` with "the actor waits for a node that may have its last writes" until the second node was started again.

- **Nothing was lost.** Every write that was confirmed was in the bucket, and its own node lived all the time.
- **The cause:** the last write of that actor had been answered with an error, and every confirmed one was in the bucket.
  In just that case the node kept no note that the second node owed it nothing. Its ownership record named the second node all
  the same, so the actor waited for it.
- **Since when:** 0.20.0. It needs the bucket to stop, the second node to die in the same moment, and one
  write under way, so earlier tests did not meet it.
- **The repair:** the node keeps that note now. A test on three nodes failed before it and passes after. The simulation makes
  the case too, and finds the fault in a model without the note.

The other nine rounds passed. In all ten, 33 actors were given up by their node, and 1,069 acknowledged writes were at that moment held by a
peer only. The slowest answer took 7.5 s. In the four rounds `told`, all 64 answers to a read stood though an upload of the dead
node landed after them.

**With the repair the cell passed,** on the same evening: a build of `a315a1cad`, which is 0.32.0 with that repair, in all ten rounds ([its
verdict](verdict-hung-repaired.txt)). 34 actors were given up, 1,441 acknowledged writes were then held by a peer only, and every actor took
writes again while the second node was away. Two of them were in the very case that failed before. The verdict of 0.32.0 stays FAIL.

## Gated answers

In a class with [`writes = "gated"`](../../../docs/build/what-saved-means.md#gated-writes) an actor goes on with the next event while
its answers wait for the bucket. This cell asks whether anybody is ever told of a write that is then lost.

- **705,936 acknowledged writes, and nothing that was told was lost, renumbered or doubled,** whether it was told in an answer, on
  a socket, to another actor or in a request to an outside server.
- **Each of the nine kills hit a node that held answers back,** 64 to 130 of them.
- **One upload carried 7.3 answers** on average (6.8 in the test of 0.31.0).
- **After a kill every one of the 24 ledgers was read again within 17 to 26 s** ([each kill](gated.csv)). The longest request took 4.5 s.
  36,397 requests ended with an error, and the callers sent them again.

## Many deaths

**873,044 acknowledged durable writes, none lost and none doubled:** 691,794 of the soak driver and
181,250 of the ledgers and the chat rooms beside it. No takeover read was stale and no alarm was missed.
Plain writes promise less: 4 of 240,349 in the ledgers were lost, and 4 of 439,561 of the soak driver.
Every one of the 138 actors in the bucket was opened by each node at the end.

**The upgrade went through under the load and the kills** ([log](upgrade.txt)). Both apps were finalized 11.5 minutes after the
start.

**What a read answered stands.** 12 actors were only read, 16,933 times over two hours, each time through the next node. No
answer ever changed.

**After a kill an actor answered again in 17.4 s** (median), a chat room in 17.8 s. About 14 of these seconds are the lease of
the dead node, which has to run out first. That is about a second longer than in the [test of
0.31.0](../2026-12-31-v0.31.0-kill-test/README.md), and the same as in that of
[0.30.0](../2026-12-31-v0.30.0-kill-test/README.md) ([both side by side](pause.txt)):

| | 0.30.0 | 0.31.0 | 0.32.0 |
| --- | ---: | ---: | ---: |
| Ledgers, median and slowest | 17.4 s, 22.1 s | 16.4 s, 20.9 s | 17.4 s, 26.6 s |
| Rooms, median and slowest | 18.4 s, 22.7 s | 17.6 s, 20.8 s | 17.8 s, 25.8 s |
| Ledgers, 90th percentile | 20.6 s | 17.7 s | 20.6 s |

**The bucket was slower for one server this time.** Beside the cells, each server sends the same three small requests all the time
([probe.csv](probe.csv)). During this cell a read took 43 ms on average on the first server, against 11 to 14 ms in the same cell of 0.31.0, and a
listing 249 ms against 155 to 160. The servers themselves were as busy as last time. The steps that wait for the bucket are the ones that took
longer. This fits, but one run of each version cannot prove that it is the whole difference.

A write of the strict ledgers took 75 ms in the median and 1.9 s at the 99th percentile. The slowest restore took 9.7 s.

## Six nodes, two on each server

- **94,453 acknowledged writes in three modes, none lost or doubled,** through each of the six nodes and from the bucket alone.
- **When a server died with both its nodes,** some actors had their owner and their witness on it. Nobody answered for them until a
  node that knew their last writes was back: the longest write took 64 s, and nothing was missing. In the two modes
  without a witness every actor took writes again within 17.1 s.

## Apps that begin with this version

- **Writes:** 26,103 acknowledged in three write modes, none lost or doubled, through each node and from the bucket alone.
- **Files:** 1,637 files, each whole.
- **Encryption:** 39,549 objects of the bucket were read. None had a text of the encrypted app. The same search
  found the plain app's text in its state, its runs and all 818 of its files.
- **Jobs:** 768 planned runs, each recorded once by its id. 11 deliveries were cut by a kill and made again. All 74 runs
  asked for by hand happened once, though each was asked for twice.
- **Missed dates:** 123 in the two apps, all at a kill and all counted. After an outage only the latest
  missed date of a job runs.
- **Limits:** 11 floods; 89,986 requests refused with 429, 9,661 let through, no node above the limit. The other app got no 429.

## A node and its witness

This cell loses both holders of a peer-held write before the bucket has it, which is more than that mode
protects from. **Seven of the eight rounds in which the second holder was gone, or came back too late, lost acknowledged writes:**
86 in all, of 105,365 acknowledged in the cell. The four rounds in which the second holder came back in time lost none
([pairs.csv](pairs.csv)).

74 of the 86 were lost in one round, by two actors, and the oldest of them was 2.2 s old. In the other six rounds 1 to 4 writes were lost,
the oldest 0.14 s old. Later writes were given 52 of the lost numbers again.

**Fewer than before, though the number swings from run to run.** With the servers to itself, as here, the cell gave:

| Version | Peer-held writes confirmed before the kills | Lost |
| --- | ---: | ---: |
| 0.29.0 | 67,682 | 384 |
| 0.30.0 | 70,015 | 138 |
| 0.32.0 | 70,534 | 86 |

0.31.0 ran it beside *many deaths*, which costs more, so its 459 do not belong in this table.

**The limit held:** an actor confirms no new write while its oldest waiting one is more than 2 s old, so it can lose what it wrote
within 2 s at most. The widest loss here was 1.8 s.

## Starts

Each node was stopped twice in a row. Four of the six stops were complete, among them all three within 40 s of a start. No
start after a complete stop waited for an old lease, and none after a kill or an incomplete stop took one before its 15 s
were over. None of the 211,421 acknowledged writes was lost.

## Old tenures, short history

Every node was killed twice, so that most of what an actor had written since its node took it was
older than the 300 s that the bucket kept.

- **Writes:** 922,943 acknowledged in three write modes, none lost or doubled, through each node and from the bucket alone.
- **Flushes:** all 122,950 answers of `flush` held. 613 more were cut by the kills and answered nothing.
- **Restores:** 1,428, the slowest 3.2 s. None replayed more than 64 segments.
- **Every one of the 249 actors** was opened by each node at the end.

**Copies that nobody uses.** A node removes the local copy of an actor that nobody used there for a time, here one hour. 60 actors
got five writes each and were then left alone. By the nodes' logs the copies of all 60 were removed. All 300 writes were there in
each of five readings: from the bucket twice and through each node.

## Paused owner and moving clock

Two cells that run [on one workstation](../../kill/README.md#paused-owners-and-moving-clocks), three nodes and a simulated bucket, on the same day
with the same version. Both passed: none of the 519 and 1,297 acknowledged writes was lost or doubled.

- **Paused owner:** the node that owns the actors is stopped four times, for 4 to 32 s, and then goes on.
- **Moving clock:** in eight rounds the clock of that node jumps, runs at another speed, or is set back. Its alarm rang once each time.

## Not covered

Encrypting the files of an existing app. Changing a class's mode under load: the release's own tests do that. Machines that lose
power (the processes were killed, the servers ran on), a network cut between nodes, a bucket that is slow or refuses on purpose, other
buckets, and a rollback. The upgrade was tried one way: from 0.31.1, each node killed and not stopped.
