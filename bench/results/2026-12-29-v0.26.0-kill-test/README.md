# The kill test of 0.26.0

Three nodes on three servers and a real S3-compatible bucket, on 2026-12-29, with the published
0.26.0. **All five cells passed.** No round was void and nothing was run again. The
[plan](../../kill/PLAN.md) says what each cell is for. The [gates](gates.md) were committed before the
first cell and did not change.

| Cell | What ran | Result |
| --- | --- | --- |
| Many deaths | Two hours, 39 SIGKILLs, upgrade from 0.25.0 under load | PASS ([verdict](verdict-many.txt)) |
| Apps that begin with 0.26 (new) | 38 minutes, 12 SIGKILLs; one plain and one encrypted app with jobs, files and limits | PASS ([verdict](verdict-apps.txt)) |
| A node and its witness | 12 rounds, four of each ending | PASS ([verdict](verdict-pairs.txt)) |
| Uploads that hang | Six rounds | PASS ([verdict](verdict-hung.txt)) |
| Starts | Six stops, three SIGKILLs | PASS ([verdict](verdict-starts.txt)) |

It took 2 h 41 min, since the cells but Starts ran beside many deaths. Old tenures with a short history was
left out; the gates say why. [metrics.csv](metrics.csv) has every number.

## Many deaths

**845,811 acknowledged durable writes, none lost and none doubled:** 664,556 of the soak driver and
181,255 of the ledgers and the chat room beside it. No takeover read was stale and no alarm was missed.
All three nodes began on 0.25.0 and were upgraded and finalized in 11.5 minutes, under the load and the
kills ([log](upgrade.txt)). Plain writes promise less: 2 of 240,836 in the ledgers were lost.

### The time from a kill to the first acknowledged write

By `bench/kill/pause.py`, from the logs of both runs; reported, not judged ([all of it](pause.txt)):

| | 0.25.0 | 0.26.0 |
| --- | ---: | ---: |
| Ledgers, median | 17.2 s | 16.4 s |
| Ledgers, slowest | 22.6 s | 23.7 s |
| Rooms, median | 20.6 s | 18.0 s |
| Rooms, slowest | 25.6 s | 22.6 s |
| Ledgers, mean from the end of the lease until the node is fenced | 0.93 s | 0.12 s |
| Mean PUT | 126 ms | 71 ms |

By kill, the pause was 0.88 s shorter for the ledgers (95 %: 0.54 to 1.24) and 2.21 s for the rooms (1.46 to
2.94). **Not all of it is the version's:** the bucket answered almost twice as fast this time. The earlier
fence, 0.8 s, is far more than a faster bucket explains. How much of the rest is the bucket's cannot be told
from two runs.

## Apps that begin with 0.26

- **Writes:** 26,182 acknowledged in three write modes, none lost or doubled, through each node and from the bucket alone.
- **Files:** 1,641 files (878 MB), each whole.
- **Encryption:** 39,584 objects of the bucket were read. None had a text of the encrypted app. The same search
  found the plain app's text in its state, its runs and all 820 of its files.
- **Jobs:** 760 planned runs, each recorded once by its id. 12 were cut by a kill and delivered again. All 74 runs
  asked for by hand happened once, though each was asked for twice.
- **Missed dates:** 74 in each app, all at a kill and all counted. A job that is due every minute can lose a date when its
  node dies: after an outage only the latest missed date runs.
- **Limits:** 11 floods; 90,090 requests refused with 429, 9,664 let through, no node above the limit. The other app got no 429.

## A node and its witness, and uploads that hang

The first loses both holders of a peer-held write before the bucket has it, which is more than that mode
protects from. All eight rounds in which the second holder was gone, or came back too late, lost acknowledged writes:
689 in all, none older than 4.4 s. The four rounds in which it came back lost none ([pairs.csv](pairs.csv)).

The six rounds with hanging uploads lost nothing. 34 actors were given up by their node, 1,388 acknowledged writes
were at that moment held by a peer only, and the slowest answer took 9.2 s.

## Starts

**What was void for 0.25.0 now has its answer.** Each node was stopped twice in a row. All three stops
within 40 s of a start were complete; from 0.21.0 to 0.25.0 none was. No start after a complete stop waited for
an old lease, and none after a kill or an incomplete stop took one before its 15 s were over.

**Two of the other three stops, under load, were not complete,** and the next start took 14 s instead of 3 to 6. The
logs show why: the bucket had lost the answer to the release of one or more actors. Such a request may still land, so the
next start waits, by design. No write was at risk.

## Seen beside the gates

**One node once warned that its clock was off, and it was not.** It logged 1,002 ms from the other nodes, just over
the 1,000 from which it warns, while another node was dead. After the run the time service of all three machines had
their clocks within 0.2 ms. Nothing goes by that measure, and the alert waits for five minutes.

## Not covered

Machines that lose power (the processes were killed, the servers ran on), a network cut between nodes, a
bucket that is slow or refuses on purpose, other buckets, and a rollback. The upgrade was tried one way:
from 0.25.0, each node killed and not stopped. The encrypted app was new; turning an app of 0.25 into an encrypted
one was not part of it.
