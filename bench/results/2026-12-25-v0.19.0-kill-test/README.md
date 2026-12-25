# Kill test of 0.19.0

Three nodes on three servers and a real bucket, on 2026-12-25, by [gates](gates.md)
committed before each cell began. It is about 0.19.0 as
published. 0.19.1 and later versions are not covered by it.

**0.19.0 lost no acknowledged durable write by itself and doubled none**, in any cell.
Writes were lost only where the loss was accepted with `wasmkeep actor accept-loss`, after a node and its witness had died together. Not every cell passed: one
run of Starts failed its gate on how long a start waits and the other is void; the first run
of old tenures as shipped is void and the second passed; and in one of the first rounds of a
node and its witness our own tool gave up three writes that it should not have. Every run
is listed.

| Cell | Commit | SIGKILLs | Durable writes acknowledged | Lost | Verdict |
| --- | --- | --- | --- | --- | --- |
| Many deaths, 2 h | `03d2f233` | 39 | 667,217 | 0 | **PASS** ([verdict](verdict-many.txt)) |
| Starts, 44 min | `276dacb2` | 5 | 317,322 | 0 | **FAIL**, and void ([verdict](verdict-starts-1.txt)) |
| Old tenures, short history, 1 h 55 | `276dacb2` | 6 | 917,058 | 0 | **PASS** ([verdict](verdict-short.txt)) |
| Old tenures, as shipped, 3 h | `276dacb2` | 3 | 1,424,173 | 0 | **VOID** ([verdict](verdict-shipped-1.txt)) |
| A node and its witness, 30 rounds | `276dacb2` | 60 | 167,050 | within the contract, but for 3 that our tool gave up | **FAIL** ([verdict](verdict-pairs-1.txt)) |
| Starts, a second time | `d9c63129` | 5 | 326,141 | 0 | **VOID** ([verdict](verdict-starts-2.txt)) |
| A node and its witness, a second time | the published 0.19.0 | 64 | 167,642 | within the contract | **PASS** ([verdict](verdict-pairs-2.txt)) |
| Old tenures, as shipped, a second time | the published 0.19.0 | 3 | 1,442,691 | 0 | **PASS** ([verdict](verdict-shipped-2.txt)) |

## What ran

Each binary is a build of that commit of `main` with the version set to 0.19.0; the gates
name the SHA-256. 0.19.0 is released from `d9c63129` and what only changes
documentation and the version. **The release's own binary is another build of the same
source:** it is built by CI for `x86_64-unknown-linux-gnu` against glibc 2.28
(`scripts/build-portable.sh`), and these natively on one workstation, so that they need
glibc 2.39. Only the last two cells run the published file.

Why three builds: the first cell had begun when an upgrade test found a fault in what a
node says about being ready ([#1058](https://github.com/WasmKeep/wasmkeep/pull/1058)); and
a review found one in what a node does whose lease was replaced
([#1059](https://github.com/WasmKeep/wasmkeep/pull/1059)). The cells before each fix were
not run again for it: neither changes how a write is made durable.

## What it shows

- **After every death of one node, every actor answered again.** The longest that a write waited was
  63.0 s, in Starts, where nodes die just after they started. In many deaths the first
  write after a kill was acknowledged after 17.6 s in the median, strict and batched, and
  16.9 s `peer-held`; 21.3 s at worst.
- **Actors held for long do not get stuck.** On 0.18.4 and before, a `peer-held` actor
  whose node had held it for longer than the history is kept could be refused by every
  node for good. In the cell with the short history, 25 to 36 such actors of that mode were
  on the node at each of the six kills. All answered.
- **`peer-held` actors get their snapshots.** Of 11,343 restores in the cells
  but the rounds, 3 replayed more than 64 segments, and none more than 66. On 0.18.4 it was
  up to 1,140.
- **What a flush said was durable was durable**: 540,086 answers of `storage.flush`, with
  2,919 flushes cut in the middle of their upload, 1,349 of them in a strict class.
- **Nodes read early for a takeover**, and restores used what they had read.
- **A node that says it is ready takes its peers' calls**: 0 of 780 sent just after that
  were refused.

## The run of Starts that failed

Two starts were ready 5.4 and 5.7 s after their start command, though the stop before them
was not complete, and the gate wanted more than 10. They had been down for 15 and 10 s by
then: the driver started all three nodes when the last had stopped. The wait counts from
the last time that the earlier process renewed its lease, not from the start command, and
by the node's log each had waited it out. One start after a complete stop took 11.7 s where the gate allowed
10; its log says that it waited for nothing, and the start itself was slow. So the line of
the gates measured the wrong thing. It was written anew, to be judged by the leases in the
bucket, before the second run. The first stays a FAIL.

It was void too: 2 of 14 clean stops were complete and 8 were wanted. That is a finding
about the quick restart of 0.19 on a bucket in trouble:

- From about 11:10 to 12:04 UTC the bucket did not answer 1,362 requests that delete old
  history (at most 100 keys each) within 30 s, in two cells and on all three nodes. The histories did not grow, so
  most of those deletes seem to have been carried out. A strict write took 472 ms in the
  median in that cell, and 85 ms in the next one.
- After a request without an answer a stop does not count as complete for 40 s, and the
  next start waits for its earlier lease. That is by design, since what was not answered may still land.
  With such a bucket a restart is as slow as before 0.19.
- **One did land late.** A lease write of a process killed with SIGKILL changed the bucket
  at least 5 s after that process had ended. The next process on that node found its
  lease changed and waited again. Its log says "another process runs with this node id",
  which misleads: there was none.
- Nodes lost their leases with nobody killed, and their actors were given up and restored,
  some from their witness. No write was lost.

It was not the test's load alone: in the hour and three quarters after 12:04 the same load had no
delete without an answer. What it was, we do not know. Later that day, with nothing else
running, the same bucket answered 946 of 946 requests to delete in ten minutes
([numbers](deletes.csv), `deletes.py`): one key in 0.02 s in the median, 100 keys in one
request in 1.1 s, 1,000 in 11.7 s, and 100 keys in 2.9 s, 11.1 s at worst, with 20 such requests at once.
It seems to delete the keys of a request one after another.

## The second run of Starts, void

All its gates passed. By the leases in the bucket, 27 starts after a kill or a stop that
was not complete took their lease 15.1 s after the last write of the one before at the
soonest, where 15 s are due, and 11 starts after a complete stop waited for nothing. It is
void because 5 of 14 clean stops were complete and 8 were wanted: the bucket lost answers
again, for 84 lease writes and 144 releases. So on such a day the quick restart comes for
one stop in three. It was not run a third time.

## The run of old tenures that is void

All its gates passed. At each kill at least 10 actors of each write mode must have been on
that node for longer than the history is kept, or the kill shows nothing about old
tenures. At the kills of a and b, and at the clean stop, there were 11 to 32. At the kill of c there were 5 strict, 4
batched and no `peer-held` ones: node c had lost its lease twice while the bucket was in trouble, and its
actors had gone to the others.

The second run, on the published file and with the bucket well, had 12 to 37 of each mode at
all four, and passed.

## The rounds of a node and its witness that failed

28 of 30 rounds passed, one was void, and one failed: three writes acknowledged after the
recovery were not in the bucket once all nodes had been stopped cleanly.

They were not lost then. The bucket took 0.7 to 1 s for each write, the owner's stop ended with three
uploads left, and its witness still held them. `cluster verify` named the actor, said that
no node serves it before that witness has given what it holds, and ended with exit code 1.
Then the next round ran `wasmkeep actor accept-loss --node` for its own actors. That
command takes every actor that waits for the node, so it gave this one up as well, and
said so in its output. The tool names its actors now.

Two things to know from it. **A clean stop does not always empty the witness**: with a slow
bucket, keep the data directories of all nodes until `cluster verify` names no actor that
waits. Its exit code does not tell while the witness is up: it is 0 then. And
**`accept-loss --node` can take more than you expect**: run `cluster verify` first and read
which actors wait.

**In 0.19.0, what is left on the witness stays there until somebody calls the actor.** Tried apart,
on one workstation ([numbers](leftover.json)): six actors got 20 writes each just as the
bucket began to answer a second late, and all three nodes were stopped cleanly. 17 writes of each were
left. The nodes were started again and nobody called the actors: 12 minutes later the
bucket still had none of the 17. Then each was read once. All 120 writes were there, and in the bucket 7.9 s after
the first of the six was asked. Until then they are on one disk.

In the 19 valid rounds in which the loss was accepted, writes were lost every time, as the
contract allows: the newest ones of an actor, 1.9 s of them at most.

## The second rounds, passed

On the published file and with the tool corrected: 30 valid rounds, 10 of each ending, and
none failed. Two of the first 30 were void, since no actor that had lost both nodes was
being written to when they died; the gates say to run such a round again, and rounds 31 and
32 took their places. In all 20 rounds in which the loss was accepted writes were lost, 1,710 in
all: the newest ones of an actor each time, over 1.94 s at most, where the contract allows 2 s.

**An actor was down though its owner lived**, in one round. An upload to the bucket hung
from 13 s before the kill, the write waited its 30 s, and the node gave the actor up. To
take it back it needed the actor's witness, and that was one of the two nodes killed: 503 to all 37 requests, until the
witness was back. Then every acknowledged write was there. It takes both faults at once.

## Not covered

Machines that lose power (the processes were killed, the servers ran on), a network cut
between nodes, a bucket that is slow or refuses on purpose rather than by chance, operator
commands during faults, an upgrade during the load, other buckets than this one. Plain
writes, which promise nothing, were counted: 9 of 235,197 acknowledged ones were lost in
many deaths, and none was doubled.
