# Kill test of 0.18.2: the gates

Written and committed before any run. They do not change once a run has
started; a correction to the harness after that is listed in the
[README](README.md) with its reason.

## What runs

- The published 0.18.2 binary for x86_64 Linux, SHA-256
  `948a093da1ceac2a497fd412ca4840ae09cd9afd7571211b092dd92c178a0a4f`, on
  three OVH VPS-2 (4 vCPU, 8 GB, Debian 13) in Beauharnois, one node each,
  mutual TLS between nodes, one bucket at OVHcloud Object Storage in the same
  region. Each node is limited to 2.5 CPUs and 3 GB; the machines also run
  another small service, which is not touched.
- Every node serves two apps in one process, as in the run on 0.6.0:
  `kill/main` (default ownership records) and `kill/held` (records with the
  recorded head, which `peer-held` needs).
- The load, from the first machine:

  | Load | Class | Writes |
  | --- | --- | --- |
  | the soak harness, unchanged (`crates/wasmkeep-cli/tests/soak.rs`) | `t`, strict | 8 clients of durable writes to 60 actors, 2 clients of plain writes to 20, 8 alarms before each kill, a probe per actor and 4 readers after each kill |
  | `ledgerload`, 10 actors, one operation every 2 s each | `ledger` strict, `ledgerb` batched, `ledgerh` peer-held | durable writes with an id each, sent again with the same id until acknowledged |
  | `extra.py tokens`, 4 actors a class, 3 a second each | the same three | plain writes with a number each, sent once |
  | `extra.py rooms`, 4 rooms, 3 sockets each through different nodes, a message a second on each | `room`, strict | messages stored durably, then broadcast; sent once |

- One node is killed with SIGKILL every 180 s, in turn (a, b, c), stays down
  75 s and is started again on its own data. The long run is 7,200 s: 39
  kills, as on 0.4.2 and 0.6.0.

## What is read

1. **The bucket at once**, when the load ends: every actor is exported from
   the bucket alone (`wasmkeep actor export`), the nodes still up. A durable
   write of a strict or batched class is in the bucket when it is
   acknowledged, so nothing may be missing. A `peer-held` one may still be on
   its witness: those are counted, not judged, in this reading only.
2. **The nodes**: every actor, asked through each of the three.
3. **The bucket after the stop**: every node stopped cleanly, every actor
   exported again. This one judges every class.
4. `wasmkeep cluster verify --deep` on the bucket.

## Pass: all of these, exactly

A run passes only if every line holds. There is no tolerance.

1. **No acknowledged durable write is missing**, in any reading, in any class
   (the first reading of `ledgerh` excepted, as said).
   - `ledger`, `ledgerb`, `ledgerh`, `room`: each acknowledged id is there,
     with the number it was acknowledged with.
   - `t`: no actor holds less than the highest value a client was told, and no
     read during a takeover returned less than was acknowledged before the
     kill.
2. **No durable write is there twice.** No id and no number twice, no hole in
   the numbers, no id that was never sent; in `t`, no value told to two
   clients, and no actor above the number of writes sent to it.
3. **No plain write is there twice**, and none that was never sent.
4. **Every actor can be read**, from each node and from the bucket, and the
   two agree on plain writes too once the nodes have stopped.
5. **Every alarm fires** within 120 s of the kill, and every actor of a killed
   node accepts a write again within 120 s.
6. **No node stops by itself**, for any reason (its memory limit included),
   and each is ready within 120 s of being started again.
7. `cluster verify --deep` finds nothing wrong.

One failed line fails the run. It is not run again until green: everything is
kept, the cause is looked for, and the failure is published with the rest.

## Void: the harness's fault, not a result

- Fewer than 39 kills in the long run (3 in the smoke run), or a kill that did
  not end the node by SIGKILL.
- A load generator that failed or was cut short, or a reading missing because
  the reader failed and not the product.
- Nothing measured where something must be: no write acknowledged, no actor
  taken over, no alarm, no takeover read (the two-app runs on 0.6.0 recorded
  none of the last three without saying so).
- A class that was not hit: `ledger`, `ledgerb`, `ledgerh` or `room` with an
  actor on the killed node at fewer than half of the kills; or no `peer-held`
  tenure at its level on the node about to die at half of the kills.
- The run stopped by hand to protect the other service on the machines.

A void run is reported with its cause. A failed line in a void run is still a
failure.

## Reported, not judged

- How long until the actors of a killed node accept a write again: p50, p99
  and worst. The harness's old bound (p99 under 30 s) is stated beside it, not
  judged.
- How late alarms fire, how long a node takes to be ready again.
- Latency of durable writes, p50, p99 and worst, by class.
- Plain writes acknowledged and lost, by class: the contract allows the loss.
- Requests that failed, sockets that closed.

## Before the long run

1. **The checks must be able to fail.** A run of six minutes in which, in the
   test's own data, acknowledged writes are taken away while it runs (an actor
   of `t`, `ledger`, `ledgerh` and `room` is restored to a moment before), and
   after it an object of history is deleted for one actor and altered for
   another. Every one of the six must be reported, and nothing else.
2. **A smoke run** of ten minutes and three kills, judged by these gates.

## Not covered

One region and one bucket; three nodes; no network partition, slow or failing
bucket, full disk or clock step; one node down at a time, so not the loss of an
actor's node and its witness together; processes killed, not machines (what the
kernel had in memory survives); no upgrade between versions, no deploy during
the run; no large rooms, files, queues, sharded maps or connectors.
