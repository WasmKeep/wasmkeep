# Kill test of 0.19.0

**No acknowledged durable write was lost or doubled** in any cell that has ended, on
2026-12-25: three nodes on three servers and a real bucket, by
[gates](gates.md) committed before each cell began. Not every cell passed: one run of
Starts failed its gate on how long a start waits, and one run of old tenures is void.
Every run is listed.

| Cell | Commit | SIGKILLs | Durable writes acknowledged | Lost | Verdict |
| --- | --- | --- | --- | --- | --- |
| Many deaths, 2 h | `03d2f233` | 39 | 667,217 | 0 | **PASS** ([verdict](verdict-many.txt)) |
| Starts, 44 min | `276dacb2` | 5 | 317,322 | 0 | **FAIL**, and void ([verdict](verdict-starts-1.txt)) |
| Old tenures, short history, 1 h 55 | `276dacb2` | 6 | 917,058 | 0 | **PASS** ([verdict](verdict-short.txt)) |
| Old tenures, as shipped, 3 h | `276dacb2` | 3 | 1,424,173 | 0 | **VOID** ([verdict](verdict-shipped-1.txt)) |
| A node and its witness, 30 rounds | `276dacb2` | 60 | running | | |
| Starts, a second time | `d9c63129` | 5 | to come | | |
| Old tenures, as shipped, a second time | the published 0.19.0 | 3 | to come | | |

## What ran

Each binary is a build of that commit of `main` with the version set to 0.19.0; the gates
name the SHA-256. 0.19.0 is released from `d9c63129` and what only changes
documentation and the version. **The release's own binary is another build of the same
source:** it is built by CI for `x86_64-unknown-linux-gnu` against glibc 2.28
(`scripts/build-portable.sh`), and these natively on one workstation, so that they need
glibc 2.39. Only the last cell, the second run of old tenures as shipped, runs the
published file.

Why three builds: the first cell had begun when an upgrade test found a fault in what a
node says about being ready ([#1058](https://github.com/WasmKeep/wasmkeep/pull/1058)); and
a review found one in what a node does whose lease was replaced
([#1059](https://github.com/WasmKeep/wasmkeep/pull/1059)). The cells before each fix were
not run again for it: neither changes how a write is made durable.

## What it shows

- **Every actor answered again after every death.** The longest that a write waited was
  39.3 s, in Starts, where nodes die just after they started. In many deaths the first
  write after a kill was acknowledged after 17.6 s in the median, strict and batched, and
  16.9 s `peer-held`; 21.3 s at worst.
- **Actors held for long do not get stuck.** On 0.18.4 and before, a `peer-held` actor
  whose node had held it for longer than the history is kept could be refused by every
  node for good. In the cell with the short history, 25 to 36 such actors of that mode were
  on the node at each of the six kills. All answered.
- **`peer-held` actors get their snapshots.** No restore replayed more than 64 segments, in
  any mode, in 7,987 restores. On 0.18.4 it was up to 1,140.
- **What a flush said was durable was durable**: 321,001 answers of `storage.flush`, with
  1,771 flushes cut in the middle of their upload, 825 of them in a strict class.
- **Nodes read early for a takeover**, and restores used what they had read.
- **A node that says it is ready takes its peers' calls**: 0 of 549 sent just after that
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

It was not the test's own load that did it: in the hour and three quarters after 12:04 the same load had no
delete without an answer. What it was, we do not know.

## The run of old tenures that is void

All its gates passed. At each kill at least 10 actors of each write mode must have been on
that node for longer than the history is kept, or the kill shows nothing about old
tenures. At the kills of a and b, and at the clean stop, there were 11 to 32. At the kill of c there were 5 strict, 4
batched and no `peer-held` ones: node c had lost its lease twice while the bucket was in trouble, and its
actors had gone to the others.

## Not covered

Machines that lose power (the processes were killed, the servers ran on), a network cut
between nodes, a bucket that is slow or refuses on purpose rather than by chance, operator
commands during faults, an upgrade during the load, other buckets than this one. Plain
writes, which promise nothing, were counted: 9 of 235,197 acknowledged ones were lost in
many deaths, and none was doubled.
