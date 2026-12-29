# The kill test of 0.27.0

Three nodes on three servers and a real S3-compatible bucket, on 2026-12-29, with the published
0.27.0. **All five cells passed.** Three rounds of one cell were void and replaced, as its rules allow. The
[plan](../../kill/PLAN.md) says what each cell is for. The [gates](gates.md) were committed before the
first cell and did not change.

| Cell | What ran | Result |
| --- | --- | --- |
| Many deaths | Two hours, 39 SIGKILLs, upgrade from 0.26.1 under load | PASS ([verdict](verdict-many.txt)) |
| Apps that begin with this version | 38 minutes, 12 SIGKILLs; one plain and one encrypted app with jobs, files and limits | PASS ([verdict](verdict-apps.txt)) |
| A node and its witness | 12 valid rounds, four of each ending; three more were void | PASS ([verdict](verdict-pairs.txt)) |
| Uploads that hang | Six rounds | PASS ([verdict](verdict-hung.txt)) |
| Starts | Six stops, three SIGKILLs | PASS ([verdict](verdict-starts.txt)) |

It took 2 h 41 min, since the cells but Starts ran beside many deaths. [metrics.csv](metrics.csv) has every number.

**Not covered: `state seal --files`,** which encrypts the files of an app that is there already and is new in 0.27. It waits
for an hour twice, so with kills it needs a cell of more than two hours of its own. The encrypted app of this test
was encrypted from its first deploy.

## Many deaths

**951,273 acknowledged durable writes, none lost and none doubled:** 769,761 of the soak driver and
181,512 of the ledgers and the chat room beside it. No takeover read was stale and no alarm was missed.
All three nodes began on 0.26.1 and were upgraded and finalized in 11.5 minutes, under the load and the
kills ([log](upgrade.txt)). Plain writes promise less: 2 of 241,888 in the ledgers were lost.

### Beside 0.26.0

The same cell on the same day, seven hours apart. Reported, not judged ([the pauses](pause.txt)):

| | 0.26.0 | 0.27.0 |
| --- | ---: | ---: |
| From a kill to the first acknowledged write, ledgers: median | 16.4 s | 16.7 s |
| The same, slowest | 23.7 s | 20.9 s |
| Rooms: median | 18.0 s | 17.9 s |
| Rooms: slowest | 22.6 s | 20.7 s |
| A durable write, strict: median | 63 ms | 66 ms |
| Strict: 99th percentile | 1.03 s | 1.50 s |
| Batched: median | 77 ms | 68 ms |
| Held by a peer: median | 19 ms | 18 ms |
| Held by a peer: 99th percentile | 0.65 s | 1.17 s |
| Mean PUT | 71 ms | 62 ms |

**By kill, the ledgers came back 0.54 s later (95 %: 0.24 to 0.86),** the rooms no later than chance allows. That is not
because the whole run was slower. For the first 40 minutes 0.27.0 was as fast as 0.26.0, or faster. After that the median of a
strict write away from any kill rose from 57 to 69 ms, the bucket had more answers over 250 ms (3.3 % of the PUTs
against 2.8 %), and the takeovers took longer too. That points to the bucket at that hour. **Two runs at two
times of a day do not prove it,** and only both versions in the same hour could.

## Apps that begin with this version

- **Writes:** 26,150 acknowledged in three write modes, none lost or doubled, through each node and from the bucket alone.
- **Files:** 1,640 files (874 MB), each whole.
- **Encryption:** 39,590 objects of the bucket were read. None had a text of the encrypted app. The same search
  found the plain app's text in its state, its runs and all 822 of its files.
- **Jobs:** 757 planned runs, each recorded once by its id. 11 were cut by a kill and delivered again. All 74 runs
  asked for by hand happened once, though each was asked for twice.
- **Missed dates:** 76 in one app and 73 in the other, all at a kill and all counted. After an outage only the latest
  missed date of a job runs.
- **Limits:** 11 floods; 90,128 requests refused with 429, 9,665 let through, no node above the limit. The other app got no 429.

## A node and its witness, and uploads that hang

The first loses both holders of a peer-held write before the bucket has it, which is more than that mode
protects from. All eight valid rounds in which the second holder was gone, or came back too late, lost acknowledged writes:
748 in all, none older than 6.7 s. The four rounds in which it came back lost none ([pairs.csv](pairs.csv)).

**Why three rounds were void:** none of the actors that lost both holders got a write acknowledged in the second before the kill, so the
round would prove nothing. Some seconds into the load most of the actors wait at once, for 3 to 5 s. That is what
a full [backlog](../../../docs/protocols/witnesses.md) does: a peer-held write waits when too much of its actor is still on its way
to the bucket. It happened in every round, in those of 0.25.0 and 0.26.0 too. Here three kills fell into it.

The six rounds with hanging uploads lost nothing. 34 actors were given up by their node, 1,401 acknowledged writes
were at that moment held by a peer only, and the slowest answer took 10.2 s.

## Starts

Each node was stopped twice in a row. All three stops within 40 s of a start were complete. Two of the other
three, under load, were not, and the next start took 13 s instead of 3 to 4: the bucket had lost the answers to releases of
actors, and such a request may still land. No start after a complete stop waited for an old lease, and none after a
kill or an incomplete stop took one before its 15 s were over.

## Seen beside the gates

**One node warned once that its clock was off,** by 1,038 ms from the other nodes, while one of these had been dead for some
seconds. The same happened once in the test of 0.26.0. After both tests the time service of all three machines had their
clocks within 0.3 ms, so both warnings were wrong. Nothing goes by that measure, and the alert waits for five minutes.

## Not covered

Encrypting the files of an existing app, as said above. Machines that lose power (the processes were killed, the servers
ran on), a network cut between nodes, a bucket that is slow or refuses on purpose, other buckets, and a rollback. The
upgrade was tried one way: from 0.26.1, each node killed and not stopped.
