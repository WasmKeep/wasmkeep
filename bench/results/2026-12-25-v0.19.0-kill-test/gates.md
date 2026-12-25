# Kill test of 0.19.0: the gates

Written and committed before any run on the servers. They do not change once a run
has started; a correction to the tools after that is listed in the results with its
reason. One addition was made while the first cell ran, before any other had begun:
[a second binary](#a-second-binary), and line 11. And Starts, which failed, runs a
[second time](#starts-a-second-time) by a corrected line 6; both runs count as listed. What the test must contain is [the plan](../../kill/PLAN.md).

## What runs

- A build of `main` at `03d2f233` with the version set to 0.19.0 by
  `scripts/release_bump.py` and nothing else changed, for x86_64 Linux, SHA-256
  `98fe36613dd45eecccd57607a5e7a9aa825a5b0149616a945aea765975b753c4`. It is a
  candidate and not the published file: if the release differs from it in the
  product, this test does not speak for the release. The guests are built from the
  same source.
- That binary runs the first cell, many deaths. The others run
  [the second one](#a-second-binary).
- Three OVH VPS-2 (4 vCPU, 8 GB, Debian 13) in Beauharnois, one node each, mutual
  TLS between nodes, one bucket at OVHcloud Object Storage in the same region, a new
  prefix for each cell. The machines also run another small service, which is not
  touched.
- Every node serves two apps in one process: `kill/main` (version 1 ownership
  records) and `kill/held` (records with the recorded head).

  | Class | App | Writes |
  | --- | --- | --- |
  | `t`, `ledger`, `room` | `kill/main` | strict |
  | `ledgerb`, `tb` | `kill/main` | batched |
  | `hledger` | `kill/held` | strict |
  | `hledgerb` | `kill/held` | batched |
  | `ledgerh` | `kill/held` | `peer-held` |

## The cells

The plan's four, and one more for what is new in the start of a node.

| Cell | Load | What happens | Kills |
| --- | --- | --- | --- |
| **Many deaths** | the load of the [run on 0.18.2](../2026-12-24-v0.18.2-kill-test/gates.md), 7,200 s | a node killed every 180 s in turn, down for 75 s | 39 |
| **Starts** | `tenures.py`, 2,640 s | clean stops, two in a row, a kill just after a start, all three nodes stopped at once: the list below | 5 |
| **Old tenures, short history** | `tenures.py`, 6,900 s, `--history-retention-secs 300` | a, b, c, a, b, c killed, 930 s apart, down for 75 s; then a clean stop of a, 930 s later | 6 |
| **A node and its witness** | `pairs.py`: 12 `peer-held` and 4 strict actors a round, 25 writes a second each | 30 rounds, 10 of each ending, as on [0.18.3](../2026-12-24-v0.18.3-two-nodes-lost/gates.md) | 60 |
| **Old tenures, as shipped** | `tenures.py`, 10,800 s, no option set | nothing for 75 minutes; a, b, c killed, 600 s apart; after 75 more minutes a clean stop of a | 3 |

`tenures.py` writes once a second to each of 144 ledgers, 48 of each write mode, 24
of them in each class of the table (48 in `ledgerh`): each write has an id and is sent
again with it until acknowledged. A third write steadily, a third pause for 30 s every
3 minutes, a third pause once in the middle between two deaths. After an actor lost its
node, half of its clients write again at once; the other half ask until a read is
answered, and write ten seconds later. 12 more strict actors (`t`) and 12 batched
ones (`tb`) answer after `storage.flush` with the number of plain writes before it. One
event in 120 begins its flush at the very end of its 30 s, so that many are cut in it. The
one after that writes nothing and flushes: its answer is about the cut one's write.

Starts, seconds after the beginning. Unless it says otherwise, a node is started again
at once:

| At | What |
| --- | --- |
| 300 | clean stop of a |
| 480 | clean stop of b, twice in a row |
| 720 | clean stop of c, and SIGKILL one second after it was ready again |
| 960 | clean stop of a, and SIGKILL as soon as it was ready again |
| 1,200 | SIGKILL of b |
| 1,440 | clean stop of all three together |
| 1,740 | the same, and SIGKILL of c one second after it was ready |
| 2,040 | clean stop of all three together |
| 2,280 | SIGKILL of a, down for 75 s |

## The end of a cell

The load stops. The bucket is read at once: every actor exported from the bucket alone,
the nodes still up. Every actor is read through each node, and every ledger takes one
more write through each. The nodes stop cleanly, the bucket is read again, and
`cluster verify --deep` runs. (In the cell of the witness each round reads and writes
through every node itself; its end has the readings and `verify`.)

## Pass: all of these, exactly

One failed line fails the cell, and so the test. Nothing is run again until green: the
cause is looked for, and the failure is published with the rest.

1. **Every acknowledged durable write is there**, with the number it was acknowledged
   with, through each node and in the bucket, in every class. In the reading at once a
   `peer-held` write may still be on its witness: counted there, not judged.
2. **Nothing is there twice**: no id, no number, no hole in the numbers, no id that was
   never sent.
3. **Every actor answers again.** Each write is acknowledged within 120 s of its first
   attempt, whatever died meanwhile. At the end every actor is read, and every ledger
   written to, through each node. Many deaths, with clients that never pause: no ledger
   or room goes 120 s without an acknowledgement.
4. **What a flush said is durable is durable:** no `t` or `tb` actor of
   `tenures.py` holds less than the highest number it answered, in any reading, the
   bucket at once included. Each answer is higher than the one before; after a flush that
   wrote nothing, not lower.
5. **No restore replays more than 128 segments**, in any mode. A snapshot is due every
   64, and it is taken beside the writes, so a few more than 64 can be right. Every
   restore over 64 is counted and reported with its actor.
6. **A start waits when it must, and only then.** After a clean stop that was complete, the
   node is ready within 10 s; one that waits out its earlier lease needs 15. A start at once
   after SIGKILL, or after a stop that the node's log calls not complete, is **not** ready
   within 10 s: something the earlier process sent may still arrive.
7. `cluster verify --deep` finds nothing wrong, and whatever it calls whole answered.
8. **No node stops by itself**, and each is ready within 120 s of any start.
9. Many deaths: the soak harness's own checks too, as on 0.18.2 (no lost write, no value
   told twice, no stale read in a takeover, every alarm within 120 s).
10. A node and its witness: the eight lines of
    [its own gates](../2026-12-24-v0.18.3-two-nodes-lost/gates.md), unchanged.

11. **A node that says it is ready takes its peers' calls** (the cells of `tenures.py`):
    while it starts, actors on the other two nodes call one on it, until 3 s after it said
    so. Of the calls sent after it did, none is refused as signed before it started.

Reported and not judged: how long a write waited, how long each start took and after
what, how long the slowest restore took, how many objects were read early and used.

## Void: not a result

- Fewer SIGKILLs than the table says, one that did not end its node, or an action of
  the list that did not run to its end.
- A load generator that failed, a cell cut short by a guard, or a class with an actor
  that was never written to.
- **Old tenures that were not old.** Just before each kill and stop, the history of every
  actor on that node is listed. At each kill, and at the clean stop, at least 10 actors of
  each write mode must have been held for longer than the retention, with a snapshot
  taken in that tenure and nothing left of its first minute.
- No restore in one of the three modes; no object read early and used in a takeover; no
  flush answered in `t` or in `tb`, or none cut in its upload: `tb` answers "not durable"
  then, `t` is given up, which the node logs.
- Starts: fewer than 8 of its 14 clean stops complete. A stop gives an event 20 s, and one
  whose flush is on its way then leaves it unfinished, as documented.
- Starts: no call to a node just ready was answered by it.
- Many deaths, and a node and its witness: as in their earlier gates.

A void cell is run again at most once, and both are listed.

## Decided while preparing

- **The cell "Starts" is new.** The plan has one clean stop in each cell of old tenures.
  The start that waits for nothing is new in 0.19, and a wrong one would let two
  processes of one node write: it gets its own list.
- **128 and not 64** in line 5, for the reason given there.
- **The kill test runs the candidate**, not a published file, so that a failure is found
  before the release.
- **As shipped, the clean stop costs 75 minutes more**, since after its kill a node holds
  nothing old.
- **Line 6 has two sides.** In a trial one start after a clean stop took 15 s: a flush was
  still being uploaded when the stop's time was up, the node logged that the stop was not
  complete, and the next one waited, as it should.
- **The flushes are in both classes.** The fault that 0.19 fixes there was in a strict
  one, and showed when a flush that wrote nothing itself answered for a write that a cut
  one had lost.
- **Two cells run side by side.** Many deaths runs alone, each node with 2.5 CPUs and
  3 GB. After it, "old tenures, as shipped" runs beside the other three, one after the
  other: own processes, ports and prefix, each node with 1.5 CPUs and 2 GB, both
  together at most 3.5 CPUs and 5.5 GB of a machine. Most of the long cell is waiting,
  and no gate is finer than 10 s. If one of the two fails, the other goes on, unless
  that would spoil the evidence.
- **Everything stops** if one of the other service's two pages does not answer for 30 s,
  its process changes, a disk is 80 % full, a machine has less than 1,000 MB of memory
  left for 30 s, or less than 5 % of its CPU idle over 5 minutes. What was cut is void.
- **One event in 120 and not in 40** begins its flush at its end. That was changed with
  the second binary, before any cell that has these events: in trials they left half of
  the clean stops incomplete, and Starts needs complete ones.
- Pauses are no part of line 3: it is measured from each write's first attempt.

## A second binary

Every cell after many deaths runs a build of `main` at `276dacb2`, made the same way, its
version set to 0.19.0 too, SHA-256
`7f9ddadff88f3c93d183a3c23045ec55515825532a9ccbedf5dec92622911404`, with guests from its
source. Many deaths ran on the earlier one because it had been going for an hour when an
upgrade test, run elsewhere, found a fault that this build fixes
([#1058](https://github.com/WasmKeep/wasmkeep/pull/1058)): a node restarted fast said that
it was ready, and for up to a second still refused what its peers signed, so that a call
between actors got a 503. With the fix a node says that it is ready a little later, at
most by that second. It changes no write, lease or record, and those are what many deaths
judges, so that cell is not run again for it.

No other gate moves: none expects a node to be ready within a second.

Line 11 can fail: tried on one workstation with a bucket that answers in 1 ms, nodes of
the earlier build said that they were ready after 0.3 and 0.9 s, and refused 158 calls
sent after that. The second build refused 249 before it said so and none of 1,482 after.
With a bucket 15 ms away the earlier build took 1.6 s and refused none either, so on the
servers a pass says that the fault did not show, not that this test would have found it.

## Starts, a second time

The first run of Starts **failed** line 6 and was void for its complete stops, and stays
listed so. No acknowledged write was missing. What was wrong with the line:

- It counted from the start command. A node waits from the last time its earlier process
  renewed the lease. When all three nodes stopped together, two of them were down for 10
  and 15 s before the third had stopped and all were started: they were ready after 5.4
  and 5.7 s, and the line called that too early.
- It took the time to ready for the wait. One start that waited for nothing took 11.7 s.

And why only 2 of 14 stops were complete: 1,109 requests to delete old history had no
answer within 30 s, and after such a request no stop is complete for 40 s. That is a
finding about 0.19 on such a bucket, and stays in the results.

The second run, decided on after the first and written down before it starts:

- **The same list of stops, kills and starts and the same load, but for one thing.** A
  stop that finds an event of 30 s running, or a flush cut in the 40 s before it, is not
  complete, by design. In trials the flushes that are to be cut spoiled about half of the
  stops. None begins now from 80 s before a clean stop to 45 s after its time, except
  around the last stop of all three nodes (2,040 s), where they go on as before. It runs
  alone, after the other cells.
- **A third binary, the final one:** a build of `main` at `d9c63129`, made as the two
  before, its version set to 0.19.0, SHA-256
  `544786ab523abbfed0fa9de0686fa6759a2ccd0737e7ff512075c9fc2777e378`, with guests from its
  source. To the second it adds that a node whose lease was replaced or deleted releases
  nothing any more and never says that it is drained, and a stricter `check` of sharded
  maps ([#1059](https://github.com/WasmKeep/wasmkeep/pull/1059)). The two cells of old
  tenures and the one of a node and its witness ran on the second.
- **The default retention**, an hour. The cell is shorter, so no history is deleted in it.
- **Line 6 anew.** `tenures.py` reads the six node leases in the bucket several times a
  second and writes down every change. A lease holds the time of its process's last write
  as live, also after a release, and says whether the stop was complete; the lease of the
  next process holds the time of its own first write. Both are of the same machine's clock.
  - (a) After a kill, or a stop that was not complete, the next process takes the lease no
    sooner than 15 s (ttl and grace) after the last write as live of the one before it.
    What the node logs as "ready to take actors" counts too, if it is earlier. A write of
    the dead process that lands late moves that date.
  - (b) After a complete stop the node waits for nothing: the wait it logs is 0, or what is
    left of the 2 s after that last write by which two clocks may differ. How long it takes
    to be ready is reported and not judged.
  - (c) Void with fewer than 8 of the 14 stops complete, in both apps of the node, or if
    nobody read a lease for more than 2.5 s around a change of its process.
- Every other line as before.

The two cells of old tenures had begun with line 6 as it was, and are judged by it.

## A node and its witness, a second time

The first 30 rounds **failed**: in one of them three acknowledged writes were missing from
the bucket at the end, and stay listed so. The product had kept them. The gate asks for
every write in the bucket once all nodes have stopped cleanly, and the bucket was slow: the
stop ended after its 12 s with three uploads left, which the witness still held, and
`cluster verify` said so. Two minutes later the next round's `accept-loss --node` gave them
up, as it takes every actor that waits for that node. One round was void too, so that only
9 of the last kind were valid.

The 30 rounds run again, by the same gates, on the published 0.19.0
(`wasmkeep-0.19.0-x86_64-unknown-linux-gnu.tar.gz`, SHA-256
`36de51f0e8386e6d52daf179e495d0c2ebd8c604cf012afcabb8589300ab3a29`, as in its
`SHA256SUMS`; the `wasmkeep` in it
`047be106c2ea0823c49054307cebfb41c5d413b3aa10d624ad91fc2db5c531c7`; guests from
the source of `d9c63129`), with two corrections to `pairs.py`:

- A loss is accepted for the actors of the round that lost both nodes, by name, and no
  longer for a node.
- The nodes are stopped at the end of a round once each of them says that it owes the
  bucket nothing (`wasmkeep_witness_backlog_bytes`), within 120 s. How long that took is
  written down.

What a clean stop leaves on a witness, and what becomes of it when nobody calls the actor,
is looked at apart (`leftover.py`), reported and not judged.

## Old tenures as shipped, a second time

The first run was **void**: all its gates passed, but at the kill of c only 5 strict, 4
batched and no `peer-held` actors had been there for longer than the retention, since that
node had lost its lease while the bucket was in trouble. The gates allow one more run.

- **On the published file**: the release's `wasmkeep` 0.19.0 for x86_64 Linux, checked
  against its `SHA256SUMS`, the same file as in the second rounds. So this cell tests what
  people download.
- The same list, load and rules, alone, after the second run of Starts and the measurement
  of the deletes. It has the driver of the second run of Starts, so line
  6 is judged as there, and no flush that is to be cut begins around its one clean stop.
- If leases run out again because the bucket is in trouble, the times are noted and the
  cell goes on. It is judged by its rules at the end, and is not run a third time.

## Before the servers

Each kind of cell was tried on one workstation, short, with a bucket behind a delay of
15 ms: stops and kills after a start and a stop of all three nodes; tenures older than a
retention of 120 s; three rounds of a node and its witness; two deaths under the load of
many deaths. Every line held in the last three, on real output. (In the three rounds no
acknowledged write was lost, so they showed that the tools work and nothing about a loss.)
And the checkers can fail: two acknowledged writes taken out of a copy of
such a run were both reported, `bench/test_tenures_check.py` breaks each line in turn, and
`bench/test_pairs_check.py` does it for the rounds.
