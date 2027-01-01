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
of the server. Each product ran as one server; only the last row has three.
**Bold** is the best of a row.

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

## On its own disk, no bucket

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
  than one in a cloud.
- **Servers:** one of each product, and three for the killed server, all on that
  machine. So this does not show what more servers add.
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

Three servers (4 vCPUs and 8 GB each) and a real bucket in the same region. WasmKeep
0.31.0 was killed again and again while clients wrote, in [eight
tests](../../bench/results/2026-12-31-v0.31.0-kill-test/README.md) on 2026-12-31. **No test lost a write that
it had promised to keep.** We checked every write at the end, through every node
and in the bucket alone.

| Test | Result |
| --- | --- |
| 39 kills in two hours, with an upgrade from 0.30.0 under load | 931,127 confirmed writes, none lost or doubled. No stale read, no missed alarm |
| Nine kills with [`gated`](../build/what-saved-means.md#gated-writes) writes | 608,344 confirmed writes. Nobody was told of a write that was then lost |
| Six kills in 115 minutes, and the bucket keeps only 300 s of history | 921,658 confirmed writes, none lost or doubled |
| Both nodes of one server killed at once, of six | 94,401 confirmed writes, none lost. Some actors waited 65 s for a node with their last writes |
| Two new apps, one encrypted, 12 kills | 26,107 writes and 1,638 files whole. 782 scheduled runs recorded once each |
| Uploads that hang, and reads just before a takeover | None lost, and every answer stood |
| **Both holders of a [peer-held write](../build/what-saved-means.md#peer-held-writes) lost at once** | **459 confirmed writes lost in eight rounds.** That is more than this mode protects from. None lost in the four rounds where the second holder came back in time |

**An actor took writes again 16.4 s after the kill** (median; the slowest 20.9 s),
a chat room 17.6 s. About 14 seconds of it are the dead node's lease, which has to
run out first ([times](../../bench/results/2026-12-31-v0.31.0-kill-test/pause.txt)).

Plain writes, which answer before the bucket has them, lost 8 of 742,611.

If both holders of a peer-held write are gone, its actor answers `503` until one
of them is back. You can also [accept the
loss](../operate/cluster-operations.md#an-actor-that-waits-for-its-witness).

**Not tested:** power cuts, a cut network, a slow bucket, other buckets and going
back a version. The [criteria](../../bench/results/2026-12-31-v0.31.0-kill-test/gates.md) were
written before the tests ran, and two of the eight had to run twice because of [our own
mistake](../../bench/results/2026-12-31-v0.31.0-kill-test/README.md#what-we-did-wrong).

## Measure it yourself

[bench/README.md](../../bench/README.md#release-comparison) has the commands,
the versions and the settings. We would like to see [results from somebody
else](../../ROADMAP.md#wanted-an-independent-benchmark).
