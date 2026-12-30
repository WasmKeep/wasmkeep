# The kill test of 0.28.0

Three nodes on three servers and a real S3-compatible bucket, on 2026-12-30, with the published
0.28.0. **All six cells passed.** One round of one cell was void and replaced, as its rules allow. The
[plan](../../kill/PLAN.md) says what each cell is for. The [gates](gates.md) were committed before the
first cell and did not change.

**Judged again on 2026-12-30** from the same records, with stricter checks: no acknowledged write is missing that was not
before, and all 64 answers of the rounds `told` stand. The new checks do not accept three things that the first ones did: the
upgrade that ended before node b had followed, a last look at the new apps that came after their nodes had stopped, and
"none at the end" for sleeping actors where no node had looked. The verdicts here are the first ones.

| Cell | What ran | Result |
| --- | --- | --- |
| Many deaths | Two hours, 39 SIGKILLs, upgrade from 0.27.0 under load | PASS ([verdict](verdict-many.txt)) |
| Apps that begin with this version | 38 minutes, 12 SIGKILLs; one plain and one encrypted app with jobs, files and limits | PASS ([verdict](verdict-apps.txt)) |
| A node and its witness | 12 valid rounds, four of each ending; one more was void | PASS ([verdict](verdict-pairs.txt)) |
| Uploads that hang, and what a read said | Six rounds and four | PASS ([verdict](verdict-hung.txt)) |
| Starts | Six stops, three SIGKILLs | PASS ([verdict](verdict-starts.txt)) |
| Old tenures, short history | 115 minutes, six SIGKILLs, 300 s of history | PASS ([verdict](verdict-short.txt)) |

The cells ran one after another, from 05:38 to 10:17 UTC. [metrics.csv](metrics.csv) has the numbers of the
verdicts, [soak.txt](soak.txt) those of the soak driver.

## Many deaths

**890,742 acknowledged durable writes, none lost and none doubled:** 709,166 of the soak driver and
181,576 of the ledgers and the chat room beside it. No takeover read was stale and no alarm was missed.
Plain writes promise less: 1 of 241,639 in the ledgers was lost, and 2 of 481,555 of the soak driver, whose two numbers later
writes were given again.
Every one of the 138 actors in the bucket was opened by each node at the end.

**The upgrade went through under the load and the kills** ([log](upgrade.txt)). Both apps were finalized 11.5 minutes after the
start. Then `app format --enable` switched the app whose records carried no head. It waited its three minutes and named one node
that had not followed yet. That node had been killed and was back when, 17 minutes after the start, a look found that all three had. The switch asks
each node to let go of the actors that it had, and a node that misses a busy one asks again only after two minutes.
Until then the app is as it was in 0.27: no acknowledged write is at risk, but the answer to a read can still be taken back.

### Beside 0.27.0

The same cell, half a day apart. Reported, not judged ([the pauses](pause.txt)):

| | 0.27.0 | 0.28.0 |
| --- | ---: | ---: |
| From a kill to the first acknowledged write, ledgers: median | 16.7 s | 16.2 s |
| The same, slowest | 20.9 s | 22.3 s |
| Rooms: median | 17.9 s | 17.5 s |
| Rooms: slowest | 20.7 s | 22.5 s |
| Actors of the soak driver: median | 16.9 s | 17.3 s |
| The same, 99th percentile | 19.5 s | 22.3 s |
| A read during a takeover, 99th percentile | 1.5 s | 2.8 s |
| A durable write, strict: median | 66 ms | 65 ms |
| Strict: 99th percentile | 1.50 s | 1.10 s |
| Strict, the soak driver: median | 50 ms | 57 ms |
| Batched: median | 68 ms | 75 ms |
| Held by a peer: median | 18 ms | 18 ms |
| Held by a peer: 99th percentile | 1.17 s | 0.74 s |
| Mean PUT | 62 ms | 67 ms |

A longer pause was expected, since a wake can now wait for three more requests to the bucket. **The ledgers do not show it:** by kill they
came back 0.66 s sooner (95 %: 0.33 to 1.00), and the rooms no later than chance allows. The soak driver's actors do point that
way, in the slowest of them above all. Two runs at two times of a day do not tell the version from the bucket.

## What a read said stands

An upload of a dead node can land after another node took the actor and answered a read. The
[ownership record says which history is the actor's](../../../docs/protocols/hand-over.md#which-history-is-the-actors).

- **Four rounds made that happen on purpose, for 16 actors each. All 64 answers stood,** through every node and in the bucket alone. The
  node that answered had written each of the 64 ownership records first, and the next one left each of the 64 late uploads out.
  0.27.0 fails the same round, tried on a workstation.
- **In many deaths 12 actors were only read,** 16,956 times over two hours, each time through the next node. No answer ever changed.
- **The records written before an actor ran,** by the nodes' logs: 109 in many deaths, 48 in the rounds with a node and its
  witness, 73 in those with uploads that hang, one in old tenures, none in the other two cells. None failed. The verdicts say 92, 40 and 51 for the first three: they read the nodes'
  metrics, which begin at zero after each kill.
- **In every cell each app went by its records at the end.**
- **The half-hourly look at sleeping actors** ran in old tenures only: in the other cells its metrics never appeared, so there
  the gate about sleeping actors whose restore failed shows nothing. In old tenures it found none of those. It counted up to 48 at a time
  that their next wake would settle, and none at the end. It never had to take an actor itself, so that part is not tried here.

## Apps that begin with this version

- **Writes:** 26,154 acknowledged in three write modes, none lost or doubled, through each node and from the bucket alone.
- **Files:** 1,642 files (882 MB), each whole.
- **Encryption:** 39,960 objects of the bucket were read. None had a text of the encrypted app. The same search
  found the plain app's text in its state, its runs and all 822 of its files.
- **Jobs:** 803 planned runs, each recorded once by its id. 14 were cut by a kill and delivered again. All 74 runs
  asked for by hand happened once, though each was asked for twice.
- **Missed dates:** 59 in each app, all at a kill and all counted. After an outage only the latest
  missed date of a job runs.
- **Limits:** 11 floods; 90,299 requests refused with 429, 9,662 let through, no node above the limit. The other app got no 429.

## A node and its witness, and uploads that hang

The first loses both holders of a peer-held write before the bucket has it, which is more than that mode
protects from. All eight valid rounds in which the second holder was gone, or came back too late, lost acknowledged writes:
739 in all, none older than 5.9 s. The four rounds in which it came back lost none ([pairs.csv](pairs.csv)).

**Why one round was void:** none of the actors that lost both holders got a write acknowledged in the second before the kill, so the
round would prove nothing. A peer-held write waits when too much of its actor is still on its way
to the bucket ([the backlog](../../../docs/protocols/witnesses.md)), and the kill fell into such a wait.

The six rounds with hanging uploads lost nothing. 34 actors were given up by their node, 1,257 acknowledged writes
were at that moment held by a peer only, and the slowest answer took 19.6 s.

## Starts

Each node was stopped twice in a row. All three stops within 40 s of a start were complete. Two of the other
three, under load, were not, and the next start took 14 s instead of 2 to 3. No start after a complete stop waited for an old lease,
and none after a kill or an incomplete stop took one before its 15 s were over.

## Old tenures, short history

Every node was killed twice, 15.5 minutes apart, so that most of what an actor had written since its node took it was
older than the 300 s that the bucket kept. Each kill, and the stop at the end, counted for 54 to 117 actors: each held for longer than that, with the first minute of its history gone.

- **Writes:** 921,728 acknowledged in three write modes, none lost or doubled, through each node and from the bucket alone.
  The longest wait for an answer was 27.7 s.
- **Flushes:** all 120,834 answers of `flush` held. 594 more were cut by the kills and answered nothing.
- **Restores:** 1,343, the slowest 5.1 s. One, peer-held, replayed 65 segments, the others at most 64. A snapshot is
  due every 64, so the plan has more than that reported; over 128 fails.
- **Every one of the 189 actors** was opened by each node at the end.
- **The stop at the end was under load and not complete.** The next start took 14 s.

## Not covered

Encrypting the files of an existing app (`state seal --files`): it waits
for an hour twice, so with kills it needs a cell of its own. Machines that lose power (the processes were killed, the servers
ran on), a network cut between nodes, a bucket that is slow or refuses on purpose, other buckets, and a rollback. The
upgrade was tried one way: from 0.27.0, each node killed and not stopped.
