# Benchmarks

WasmKeep 0.32.0 beside three other ways to run actors on your own servers:
[workerd](https://github.com/cloudflare/workerd) 1.20261227.1,
[Rivet](https://github.com/rivet-dev/rivet) 3.1.7 and
[celld](compared-with-celld.md) 0.6.3, which is discontinued. Measured on
2027-01-01. Then, [what happens when a server dies](#when-a-server-dies).

**In short:**

- **Many actors at once: WasmKeep writes the most,** with a bucket and without.
- **One single busy actor keeps up with workerd's cluster,** with [`gated`
  writes](../build/what-saved-means.md#gated-writes), a setting of each class. The default
  mode, `strict`, wrote a quarter of that.
- **After a server dies, actors are back in about 15 seconds.** celld needed 10,
  workerd 23 and Rivet 84. None of them lost a confirmed write.

## Every write safe in a bucket

Here a write is confirmed only once the bucket has it, so it survives the loss
of the server. Each product ran as one server; only the last row has three.
**Bold** is the best of a row.

| | WasmKeep | WasmKeep, `gated` | workerd cluster (experimental) | celld |
| --- | --- | --- | --- | --- |
| Writes per second, 100 actors | 1,107 | **1,115** | 1,005 | 509 |
| The slowest 1% of those writes took at least | 8.1 ms | **8.0 ms** | 31.0 ms | 27.5 ms |
| Writes per second, one actor | 205 | **841** | 818 | 367 |
| A room's message at the last of 100 sockets, slowest | 9.5 ms | 9.8 ms | **8.8 ms** | 32.4 ms |
| First read of an actor that slept, median | 14.5 ms | 14.2 ms | **1.5 ms** | 35.9 ms |
| Server killed, until its last actor takes writes again | 15.5 s | 15.5 s | 22.6 s | **9.8 s** |

The last two rows of workerd and celld are from the evening before, on the same
machine and with the same versions.

- **One actor:** in the default mode WasmKeep uploads the writes of an actor one
  after the other. With [`writes = "gated"`](../build/what-saved-means.md#gated-writes) the writes
  that wait share an upload. It and workerd's cluster are equal here: their
  rounds overlap. You can also spread the load over [several
  actors](../build/hot-actors.md).
- **Waking up:** an idle WasmKeep actor gives up its place, so that any server
  can take it. Its first request then asks the bucket.
- **A dead server:** most of WasmKeep's time is its wait before it declares a
  server dead, 15 seconds by default (celld: 10). Every product ran with its
  defaults.

Rivet keeps its data differently: three engines, and a write counts once most
of them have it on disk. So only the killed server was measured, on the evening
before: it took 84.3 s. We did not look for the cause. celld's default mode, `fleet`, took
9.8 s too.

## On its own disk, no bucket

Here a write is confirmed once the server has saved it locally. WasmKeep flushes
it to the disk first. For all three, writes survived a killed process. We did
not cut the power. celld has no such mode.

| | WasmKeep | workerd | Rivet |
| --- | --- | --- | --- |
| Writes per second, 100 actors | **1,005** | 272 | 566 |
| The slowest 1% of those writes took at least | **12.1 ms** | 34.0 ms | 22.8 ms |
| Writes per second, one actor | 232 | **257** | 224 |
| A room's message at the last of 100 sockets, slowest | 9.5 ms | **6.7 ms** | 11.7 ms |
| First read of an actor that slept, median | **0.8 ms** | 2.1 ms | 27.8 ms |

For one actor the three are equal: their rounds overlap, and the disk sets the
pace. The last row is from the evening before, with WasmKeep 0.31.0.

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
  machines, TypeScript actors on WasmKeep (its actors were in Rust), and ways to
  save that confirm a write before the bucket has it.

Raw results, with every round:
[writes](../../bench/results/2027-01-01-214259-c683dd6d03d6-measure-counter.csv),
[rooms](../../bench/results/2027-01-01-220436-c683dd6d03d6-measure-room.csv),
[waking](../../bench/results/2027-01-01-222654-c683dd6d03d6-measure-wake.csv),
[a server killed](../../bench/results/2027-01-01-221836-c683dd6d03d6-measure-failover.csv).
From the evening before:
[waking](../../bench/results/2027-01-01-005822-72c36dac070b-measure-wake.csv),
[a server killed](../../bench/results/2027-01-01-010952-72c36dac070b-measure-failover.csv).
Their names carry the time in UTC. What one part costs, such as a language or a
workflow, is in [More measurements](measurements.md).

## When a server dies

Three servers (4 vCPUs and 8 GB each) and a real bucket in the same region. WasmKeep
0.32.0 was killed again and again while clients wrote, in [eight
tests](../../bench/results/2027-01-01-v0.32.0-kill-test/README.md) on 2027-01-01. **No test lost a write that
it had promised to keep.** We checked every write at the end, through every node
and in the bucket alone.

| Test | Result |
| --- | --- |
| 39 kills in two hours, with an upgrade from 0.31.1 under load | 873,044 confirmed writes, none lost or doubled. No stale read, no missed alarm |
| Nine kills with [`gated`](../build/what-saved-means.md#gated-writes) writes | 705,936 confirmed writes. Nobody was told of a write that was then lost |
| Six kills in 115 minutes, and the bucket keeps only 300 s of history | 922,943 confirmed writes, none lost or doubled |
| Both nodes of one server killed at once, of six | 94,453 confirmed writes, none lost. Some actors waited 64 s for a node with their last writes |
| Two new apps, one encrypted, 12 kills | 26,103 writes and 1,637 files whole. 768 scheduled runs recorded once each |
| Uploads that hang, and reads just before a takeover | None lost, and every answer stood. **One actor stayed down for almost eight minutes,** until a killed node was back: [a fault](../../bench/results/2027-01-01-v0.32.0-kill-test/README.md#the-failure-an-actor-that-stayed-down) that 0.32.1 mends. With the repair this test passed |
| **Both holders of a [peer-held write](../build/what-saved-means.md#peer-held-writes) lost at once** | **86 confirmed writes lost in eight rounds.** That is more than this mode protects from. None lost in the four rounds where the second holder came back in time |

**An actor took writes again 17.4 s after the kill** (median; the slowest 26.6 s),
a chat room 17.8 s. About 14 seconds of it are the dead node's lease, which has to
run out first ([times](../../bench/results/2027-01-01-v0.32.0-kill-test/pause.txt)).

Plain writes, which answer before the bucket has them, lost 8 of 679,910.

If both holders of a peer-held write are gone, its actor answers `503` until one
of them is back. You can also [accept the
loss](../operate/cluster-operations.md#an-actor-that-waits-for-its-witness).

**Not tested:** power cuts, a cut network, a slow bucket, other buckets and going
back a version. The [criteria](../../bench/results/2027-01-01-v0.32.0-kill-test/gates.md) were
written before the tests ran.

## Why these three

workerd, Rivet and celld do the same job as WasmKeep: small stateful objects with
a database each, on your own servers. So one counter and one chat room can be
written the same way in all of them.

We have not measured these:

- **Cloudflare's own network.** It is far from our machine: we would measure the
  distance.
- **Orleans and Dapr** keep their state in a database that you choose. The result
  would depend on that database.
- **Temporal, Restate and Golem** are built for long tasks in many steps first.
  Restate's keyed objects come close to an actor, and would be a fair addition.

The [website](https://wasmkeep.dev/compare/) says when to pick which.

## Measure it yourself

[bench/README.md](../../bench/README.md#release-comparison) has the commands,
the versions and the settings. We would like to see [results from somebody
else](../../ROADMAP.md#wanted-an-independent-benchmark).
