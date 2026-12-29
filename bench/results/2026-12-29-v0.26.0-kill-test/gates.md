# Kill test of 0.26.0: the gates

Written and committed before any run on the servers. They do not change once a run has
started; a correction to the tools after that is listed in the results with its reason.

The cells are those of [the plan](../../kill/PLAN.md#what-a-minor-release-needs-again), and
the lines those of [0.25.0](../2026-12-28-v0.25.0-kill-test/gates.md), where nothing else is
said here. New are one cell, one line in another, and that most of it runs side by side.

## What runs

- **The published file:** `wasmkeep-0.26.0-x86_64-unknown-linux-gnu.tar.gz`, checked against
  the release's `SHA256SUMS` and its provenance attestation. SHA-256 of the archive
  `da87bd3cd7edaef1b8cd75601b7d05e0a5b74684f25a99780a8acfb1f89f7179`, of the `wasmkeep` in it `ecdfb054d3426d94dcd63b15a8695b1ea01774894e174603771e8a672d75b017`. The guests, `ledgerload`
  and the harness are built from the source of the tag.
- **The version before,** which the nodes of many deaths begin with: the published 0.25.0,
  checked the same way: the archive
  `b5458c9a44d14b912d8dddd8ba33e18973cfb96b109b39c23ed1cbf6c40892b0`, the `wasmkeep` in it
  `7fa9fd4ea8b3d66c0fee70e0a281f2b828148d8ac61fef0e693b195dc0ef2fbe`.
- Three OVH VPS-2 (4 vCPU, 8 GB, Debian 13) in Beauharnois, one node each, mutual TLS
  between nodes, one bucket at OVHcloud Object Storage in the same region, a new prefix
  for each cell. The machines also run another small service, which is not touched.

## The cells

About three hours if nothing is run again.

| Part | Cell | What happens | Kills |
| --- | --- | --- | --- |
| 1 | **Many deaths, with an upgrade** | 7,200 s, a node killed every 180 s in turn, down for 75 s. The nodes begin with 0.25.0 and come back as 0.26.0 after their first death; both apps are then finalized under the load | 39 |
| 1, beside it | **Apps that begin with 0.26** | new, [below](#apps-that-begin-with-026): 2,280 s, a node killed every 180 s in turn, down for 75 s | 12 |
| 1, after that one | **A node and its witness** | 12 rounds of `pairs.py`, 4 of each ending | 24 |
| 1, after those | **Uploads that hang** | 6 rounds `hung` | 6 |
| 2 | **Starts** | 1,680 s: a, b and c each stopped twice in a row (300 s, 540, 780); SIGKILL of a (1,020) and b (1,200), each started again at once; SIGKILL of c (1,380), down for 75 s | 3 |

**Side by side,** each cell has its own processes, ports and prefix. A node of many deaths has 2.5
CPUs and 3 GB as before, one of the cells beside it 1.5 CPUs and 2 GB; together they have 3.5 CPUs and
5.5 GB of a machine. In the run of 0.25.0 the machines were never less than 79 % idle. Starts
runs alone: it reads how long a start waits, and a stop is complete only if the bucket answered
everything.

**Left out: old tenures, short history.** It is run again if collection, snapshots or restores
changed. Collection and snapshots did not. A restore did in one thing: it asks for the parts of a
history of more than 1,000 objects at once. That cell keeps 300 s of history, so it has none that
long; the actors of many deaths, an hour old, have. The new cell keeps 300 s of history too.

**Left out: the relay's trial.** The relay is the file that ran for 0.25.0.

## Pass

One failed line fails the cell, and so the test. Nothing is run again until green: the
cause is looked for, and the failure is published with the rest.

- **Many deaths, a node and its witness, uploads that hang, Starts:** the lines of 0.25.0,
  unchanged. The upgrade ends within 18 minutes: all three nodes on 0.26.0, both apps finalized.
- **Starts, one line more: a stop within 40 s of a start is complete.** From 0.21.0 to 0.25.0 none
  was (0 of 27 in the last test). Each node's second stop comes right after its start. One that
  is not complete fails the cell, unless the log of that node says that the bucket lost an answer
  in the 40 s before: what got no answer may still land, and the next start has to wait.

### Apps that begin with 0.26

Two apps from one component, `bench/keeper`, on the same nodes, created by 0.26.0. They differ in one thing:
`kill/sealed` was begun with `deploy --encrypt`, `kill/open` was not. Each has:

- twelve actors, four in each write mode (`strict`, `batched`, `peer-held`), each with a write every two
  seconds that carries an id. Every sixteenth write also stores a file, of 900 bytes to 2 MB, and now
  and then one of 20 MB, which a node writes in parts;
- twelve jobs due every minute, each with an actor of its own. It records each delivery, waits 8 s, and
  records the run by its `run_id`: a kill can fall between the two;
- a job that is started by hand once a minute, with a request id, and asked for once more with the same id;
- the operator's limits: 40 requests a second and a burst of 80 on each node, 40 ms of CPU for an event, 1 s
  for its SQL, 8 SQL calls at once. Before each kill but the first, one node gets for 20 s many times more
  requests for `kill/open` than that.

All the time the bucket is listed, and each object read once and searched for the text that every write,
file and run carries. At the end the jobs are paused, everything is read through each node, the nodes
stop, and it is read from the bucket alone.

1. **No acknowledged write is lost,** none is there twice, and none that nobody sent, in both apps and all
   modes: through each node, and from the bucket alone. Each actor acknowledges a write again within 120 s.
2. **Every file of an acknowledged write is whole,** byte by byte, through a node.
3. **Each planned run is there once by its id:** no date of a job has two runs, every run whose delivery began is
   recorded, and none belongs to another job. A run that a kill cut is delivered again with its id.
4. **A date without a run is one that a kill cost** (it was due within 150 s before or 90 s after one), and the scheduler counted it as missed:
   after an outage it starts the latest date that was missed, not all of them.
5. **A run asked for by hand happens once,** and asking again with the same id says that it is there already.
   No job has failed, and none still runs at the end.
6. **No object of the bucket has a text of `kill/sealed` in the clear,** and each object of its state and each of its files begins as sealed. Its state
   does not open without the key. What is known to stay readable is not looked for: names, sizes and times.
7. **No node lets more requests through than the limit,** and `kill/sealed`, on the same nodes, gets no 429 for it.
8. `cluster verify --deep` ends with 0 for both apps.

Void, and run again at most once: the text of `kill/open` is not found in its state, its runs and its files (then finding
none of the other proves nothing); fewer than two runs were cut by a kill; a flood was not over the limit; less than half of
the runs by hand were accepted; the scan did not end.

## Reported and not judged

What is reported for 0.25.0, and:

- **The time from a kill to the first acknowledged write** in many deaths, beside 0.25.0, by `bench/kill/pause.py`. It
  counts only kills at which both other nodes ran the new version. Expected from the
  logs of the runs before: about **1.2 s less for the ledgers** (17.2 s in the median on 0.25.0) and **2.6 s less for
  the rooms** (20.6 s), whose histories are longest. What cannot change is the lease: 15 s from its last write.
  Many deaths of 0.25.0 ran alone, and this one has company, which can only make it slower.
- In the new cell: how many runs were delivered again, how many dates were missed, how many files and bytes.

## Void

As [for 0.25.0](../2026-12-28-v0.25.0-kill-test/gates.md#void), with 0.25.0 and 0.26.0 in place of the two versions there.
Starts is void with fewer than two complete stops, or fewer than two of those soon after a start.

**Everything stops** on the same conditions as there. What was cut is void.

## Before the servers

What is new, the cell above and the second stop of Starts, was tried on one workstation, short, with a bucket behind
a delay of 15 ms and a build of the code before the release. The rest is as it ran for 0.25.0.
