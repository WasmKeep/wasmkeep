# The kill test of 0.29.0

Nodes on three servers and a real S3-compatible bucket, on 2026-12-30 and 31, with the published
0.29.0. **All seven cells passed.** One of them, a node and its witness, was void the first time and was run again, as its
rules allow. The [plan](../../kill/PLAN.md) says what each cell is for. The [gates](gates.md) were committed before the
first cell and did not change.

| Cell | What ran | Result |
| --- | --- | --- |
| Many deaths | Two hours, 39 SIGKILLs, upgrade from 0.28.0 under load | PASS ([verdict](verdict-many.txt)) |
| Apps that begin with this version | 38 minutes, 12 SIGKILLs; one plain and one encrypted app with jobs, files and limits | PASS ([verdict](verdict-apps.txt)) |
| A node and its witness | 12 rounds, four of each ending | PASS ([verdict](verdict-pairs.txt)), after a [void run](verdict-pairs-void.txt) |
| Uploads that hang, and what a read said | Six rounds and four | PASS ([verdict](verdict-hung.txt)) |
| Starts | Six stops, three SIGKILLs | PASS ([verdict](verdict-starts.txt)) |
| Six nodes, two on each server | One node killed, then both of one server at once | PASS ([verdict](verdict-six.txt)) |
| Old tenures, short history | 115 minutes, six SIGKILLs, 300 s of history | PASS ([verdict](verdict-short.txt)) |

[metrics.csv](metrics.csv) has the numbers of the verdicts, [soak.txt](soak.txt) those of the soak driver.

## Many deaths

**790,761 acknowledged durable writes, none lost and none doubled:** 609,861 of the soak driver and
180,900 of the ledgers and the chat rooms beside it. No takeover read was stale and no alarm was missed.
Plain writes promise less: 4 of 240,147 in the ledgers were lost, and 1 of 368,351 of the soak driver, whose number a later
write was given again. Every one of the 138 actors in the bucket was opened by each node at the end.

**The upgrade went through under the load and the kills** ([log](upgrade.txt)). Both apps were finalized 11.5 minutes after the
start.

**What a read answered stands.** 12 actors were only read, 16,956 times over two hours, each time through the next node. No
answer ever changed.

**After a kill an actor answered again in 17.6 s** (median of 837 recoveries; 21.1 s at most), a chat room in 18.9 s.
That was 1.4 s and 1.4 s later than in the [test of 0.28.0](../2026-12-30-v0.28.0-kill-test/README.md) ([both side by
side](pause.txt)), and [our gates](gates.md) expected it sooner. This time three other cells ran on the same servers for most of the two hours, and
the bucket answered more slowly. So we ran both versions again by turns with nothing beside them:

| | 0.28.0 | 0.29.0 |
| --- | ---: | ---: |
| Two runs each, median of the ledgers | 14.4 s and 13.5 s | 14.5 s and 13.9 s |
| Mean of 14 kills | 14.17 s | 14.14 s |

**No difference shows:** −0.03 s, and one of more than 0.45 s either way is unlikely ([numbers](pause-by-turns.txt)). So
0.29.0 is not faster here either. About 14 of these seconds are the lease of the dead node, which has to run out first.

## Six nodes, two on each server

New in this test: the third death takes a server, not a node, so an actor can lose its owner and its witness in the same moment.

- **94,511 acknowledged writes in three modes, none lost or doubled,** through each of the six nodes and from the bucket alone.
- **The actors of the first dead node went to four of the five others.**
- **One actor had its owner and its witness on the server that died.** Nobody answered for it until a node that knew its last
  writes was back: its longest write took 65 s, and nothing was missing. Every other write took 16 s at most.

## Apps that begin with this version

- **Writes:** 26,058 acknowledged in three write modes, none lost or doubled, through each node and from the bucket alone.
- **Files:** 1,635 files (874 MB), each whole.
- **Encryption:** 39,546 objects of the bucket were read. None had a text of the encrypted app. The same search
  found the plain app's text in its state, its runs and all 817 of its files.
- **Jobs:** 770 planned runs, each recorded once by its id. 10 were cut by a kill and delivered again. All 74 runs
  asked for by hand happened once, though each was asked for twice.
- **Missed dates:** 143 in the two apps, all at a kill and all counted. After an outage only the latest
  missed date of a job runs.
- **Limits:** 11 floods; 89,797 requests refused with 429, 9,664 let through, no node above the limit. The other app got no 429.

## A node and its witness, and uploads that hang

The first loses both holders of a peer-held write before the bucket has it, which is more than that mode
protects from. All eight rounds in which the second holder was gone, or came back too late, lost acknowledged writes:
384 in all, none older than 2.3 s. The four rounds in which it came back lost none ([pairs.csv](pairs.csv)).

**Why the first run was void:** in seven of its twelve rounds none of the actors that lost both holders got a write acknowledged
in the second before the kill, so the round would prove nothing. At most six rounds are run again, so the whole cell was, a
few hours later. A peer-held write waits when too much of its actor is still on its way
to the bucket ([the backlog](../../../docs/protocols/witnesses.md)), and the first run came through 34,168 writes where the
second had 98,067. No round of it failed: what it lost, 922 writes, was lost in the endings that may lose them.

The six rounds with hanging uploads lost nothing. 34 actors were given up by their node, 1,399 acknowledged writes
were at that moment held by a peer only, and the slowest answer took 12.5 s. In the four rounds `told`, all 64 answers to a read
stood though an upload of the dead node landed after them.

## Starts

Each node was stopped twice in a row. All three stops within 40 s of a start were complete, and four of the six in all. No
start after a complete stop waited for an old lease, and none after a kill or an incomplete stop took one before its 15 s
were over.

## Old tenures, short history

Every node was killed twice, 15.5 minutes apart, so that most of what an actor had written since its node took it was
older than the 300 s that the bucket kept.

- **Writes:** 921,091 acknowledged in three write modes, none lost or doubled, through each node and from the bucket alone.
  The longest wait for an answer was 29.6 s.
- **Flushes:** all 119,514 answers of `flush` held. 598 more were cut by the kills and answered nothing.
- **Restores:** 1,322, the slowest 2.9 s, none with more than 64 segments to replay.
- **Every one of the 189 actors** was opened by each node at the end.

## Not covered

Encrypting the files of an existing app (`state seal --files`): it waits
for an hour twice, so with kills it needs a cell of its own. Machines that lose power (the processes were killed, the servers
ran on), a network cut between nodes, a bucket that is slow or refuses on purpose, other buckets, and a rollback. The
upgrade was tried one way: from 0.28.0, each node killed and not stopped. In every cell but one no node came to look at the
sleeping actors, so whether one of them had a failed restore was asked in old tenures alone: none had.
