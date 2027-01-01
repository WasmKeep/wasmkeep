# Benchmarks

WasmKeep 0.31.0 beside three other ways to run actors on your own servers:
[workerd](https://github.com/cloudflare/workerd) 1.20261227.1,
[Rivet](https://github.com/rivet-dev/rivet) 3.1.7 and
[celld](compared-with-celld.md) 0.6.3, which is discontinued. Measured on
2026-12-31. Then, [what happens when a server dies](#when-a-server-dies).

**In short:**

- **Many actors at once: WasmKeep writes the most,** with a bucket and without.
- **One single busy actor is its weak spot.** workerd's cluster wrote four
  times as much: it seems to confirm writes that wait together.
- **After a server dies, actors are back in about 15 seconds.** celld needed 10,
  workerd 23 and Rivet 84. None of them lost a confirmed write.

## Every write safe in a bucket

Here a write is confirmed only once the bucket has it, so it survives the loss
of the server. **Bold** is the best of a row.

| | WasmKeep | workerd cluster (experimental) | celld |
| --- | --- | --- | --- |
| Writes per second, 100 actors | **1,043** | 868 | 552 |
| The slowest 1% of those writes took at least | **8.5 ms** | 41.8 ms | 15.5 ms |
| Writes per second, one actor | 198 | **835** | 361 |
| A room's message at the last of 100 sockets, slowest | 8.5 ms | **7.8 ms** | 33.6 ms |
| First read of an actor that slept, median | 14.3 ms | **1.5 ms** | 35.9 ms |
| Server killed, until its last actor takes writes again | 14.6 s | 22.6 s | **9.8 s** |

- **One actor:** WasmKeep uploads the writes of an actor one after the other.
  Spread the load over [several actors](../build/hot-actors.md), or try
  [`writes = "gated"`](../build/what-saved-means.md), a preview that lets writes
  share an upload. It is not in this table.
- **Waking up:** an idle WasmKeep actor gives up its place, so that any server
  can take it. Its first request then asks the bucket.
- **A dead server:** most of WasmKeep's time is its wait before it declares a
  server dead, 15 seconds by default (celld: 10). Every product ran with its
  defaults.

Rivet keeps its data differently: three engines, and a write counts once most
of them have it on disk. It is measured only in the last row, where it took
84.3 s. We did not look for the cause. celld's default mode, `fleet`, took
9.8 s too.

## One server, its own disk

Here a write is confirmed once the server has saved it locally. WasmKeep flushes
it to the disk first. For all three, writes survived a killed process. We did
not cut the power. celld has no such mode.

| | WasmKeep | workerd | Rivet |
| --- | --- | --- | --- |
| Writes per second, 100 actors | **1,122** | 269 | 548 |
| The slowest 1% of those writes took at least | **10.3 ms** | 33.7 ms | 22.7 ms |
| Writes per second, one actor | 250 | **261** | 233 |
| A room's message at the last of 100 sockets, slowest | 8.8 ms | **6.7 ms** | 15.3 ms |
| First read of an actor that slept, median | **0.8 ms** | 2.1 ms | 27.8 ms |

For one actor the three are equal: their rounds overlap, and the disk sets the
pace.

## How it was measured

- **Machine:** AMD Ryzen 9 7950X, 64 GB, Linux, a btrfs disk, nothing else
  running. The bucket was MinIO on the same disk, so it answers much sooner
  than one in a cloud. The servers of a cluster shared the machine.
- **Load:** eight clients for five seconds, a write at a time each. Rooms had
  100 sockets and 20 messages per second. 300 actors slept and were woken.
- **Rounds:** five of each, the products in turn. The tables show the median.
  Every round passed its check: no confirmed write was missing or counted twice.
- **Not measured:** CPU and memory, a cloud bucket, servers on separate
  machines, TypeScript actors on WasmKeep (its actors were in Rust), and the
  faster ways to save that some products offer, WasmKeep's too.

Raw results, with every round:
[writes](../../bench/results/2027-01-01-002830-72c36dac070b-measure-counter.csv),
[rooms](../../bench/results/2027-01-01-004543-72c36dac070b-measure-room.csv),
[waking](../../bench/results/2027-01-01-005822-72c36dac070b-measure-wake.csv),
[a server killed](../../bench/results/2027-01-01-010952-72c36dac070b-measure-failover.csv).
Their names carry the time in UTC. What one part costs, such as a language or a
workflow, is in [More measurements](measurements.md).

## When a server dies

**WasmKeep 0.30.0, 2026-12-31.** Three servers (4 vCPUs and 8 GB each)
in the same region as an OVHcloud Object Storage bucket ran [seven tests](../../bench/results/2026-12-31-v0.30.0-kill-test/README.md).
**No test lost a write that it had promised to keep,** by the readings at its end, through every node
and in the bucket alone. The [criteria](../../bench/results/2026-12-31-v0.30.0-kill-test/gates.md) distinguish
losing one server from losing both copies of a [peer-held write](../build/what-saved-means.md#peer-held-writes).

| Test | Result |
| --- | --- |
| 39 process kills in two hours, upgrading from 0.29.0 under load | 896,175 acknowledged durable writes, none lost or duplicated. No stale takeover reads or missed alarms. The ledgers lost 1 of 240,363 plain writes. |
| Six nodes, two on each server: one killed, then both of one server at once | 94,524 acknowledged writes, none lost. One actor had its owner and its witness on that server: it answered again after 66 s, once they were back. |
| Two new apps, one encrypted, 12 kills | 26,083 acknowledged writes survived, 1,640 files were intact and 765 scheduled runs were recorded once per ID. Kills interrupted 10 runs that were delivered again. The apps missed 138 dates. Only the latest missed date runs after an outage. |
| A node and its witness killed together | No loss in four rounds when the second holder returned in time. **138 acknowledged writes lost** across eight rounds when the second holder was lost or returned too late. |
| Uploads stalled for six rounds | 996 acknowledged writes held only by a peer when the owner gave up its actors. None lost. |
| Uploads of a dead node that land after a read, four rounds | What the read had answered stood for all 64 actors, through each node and in the bucket. |
| Six stops and three kills | All three stops within 40 s of startup completed. One other stop was incomplete under load. |
| Nodes that own actors for longer than the bucket keeps their history, six kills in 115 minutes | All 922,510 acknowledged writes survived with [300 s retention](../../bench/results/2026-12-31-v0.30.0-kill-test/verdict-short.txt). |

Two of the tests were [judged a second time](../../bench/results/2026-12-31-v0.30.0-kill-test/README.md#what-our-scripts-did-wrong):
our scripts had written their logs after those of an earlier test. We cut the logs where this test began.
The test of a node and its witness was run twice, for the same reason: this is the second run.
Whether the restore of a sleeping actor failed was looked at in the test with 300 s retention only. In the others no node had gone
through its sleeping actors, which one node does every half hour.

**Losing both copies can also cause a number to be issued twice.** In
the [double failures](../../bench/results/2026-12-31-v0.30.0-kill-test/pairs.csv),
14 actors lost writes. Later writes received 109 sequence numbers that
had already been acknowledged. The oldest lost write was 1.9 s old at
the first kill. The lost writes of any one actor spanned at most 1.8 s.

An actor that needs a missing witness returns `503`. Use `wasmkeep cluster verify`
to identify affected actors. Wait for the witness to return with its data
or [accept the loss](../operate/cluster-operations.md#an-actor-that-waits-for-its-witness)
with `wasmkeep actor accept-loss`. **Once you accept the loss, returning the
disks does not bring those writes back.**

The [recovery times](../../bench/results/2026-12-31-v0.30.0-kill-test/pause.txt)
pool **837 ledger recoveries and 145 room recoveries from 37 of 39 kills**.
Each time runs from the kill to one actor's first acknowledged write.
Both survivors had to be running the final version. We counted only actors
whose fence, takeover, restore and answer matched within the observation windows.
The median was **17.4 s for ledgers** (slowest 22.1 s) and **18.4 s for rooms**
(slowest 22.7 s). 118 of the ledger recoveries took more than 20 s. Other tests ran on the
same servers for most of that time.

The test killed processes and left the machines powered on. During the
upgrade from 0.29.0, each node restarted on the new version after its first kill. The test did not cover rollback, network partitions,
a bucket deliberately slowed or refusing requests, other buckets or
encrypting an app, or its files, that is there already.

The [test plan](../../bench/kill/PLAN.md) calls for a separate test when a
node owns actors longer than the bucket retains their history. The row with
300 s retention covers that case.

## Measure it yourself

[bench/README.md](../../bench/README.md#release-comparison) has the commands,
the versions and the settings. We would like to see [results from somebody
else](../../ROADMAP.md#wanted-an-independent-benchmark).
