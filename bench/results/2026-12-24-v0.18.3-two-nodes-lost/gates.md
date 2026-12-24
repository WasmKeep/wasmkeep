# An actor's node and its witness lost together: the gates

Written before any run; they do not change once a run has started. In the
[two hours on 0.18.2](../../../docs/benchmarks.md#two-hours-on-0182-killing-a-node-every-three-minutes)
one node died at a time, and in 387 of 388 takeovers of `peer-held` actors the
bucket already had everything. This test kills the node and its witness
together, while writes are acknowledged that only those two hold.

## What the contract says

From [What saved means](../../../docs/what-saved-means.md) and
[An actor that waits for its witness](../../../docs/cluster-operations.md#an-actor-that-waits-for-its-witness):

- Such an actor **waits**: 503, rather than an answer without those writes.
- If the witness comes back with its data directory, **nothing is lost**.
- If it does not, `wasmkeep actor accept-loss` ends the wait. What may be lost is
  what was acknowledged and not yet in the bucket: at most 2 s and 4 MiB of each
  actor's writes, and always the newest ones. After it the actor serves what the
  bucket holds.
- If the nodes come back after the loss was accepted, the writes stay lost.
- An actor that lost only its node, or only its witness, loses nothing.

## A round

Three nodes of the published 0.18.3 binary, a new set of actors each round: 12
in a `peer-held` class and 4 in a strict one, each written to by one client that
sends the next write, with an id of its own, as soon as the last is answered.

1. After 20 s of writes, two of the three nodes are killed with SIGKILL, in the
   middle of the writes. The pairs take turns, and so does which of the two goes
   first. Every client stops at its first failure.
2. Within seconds each actor's ownership record is read in the bucket. It says
   which actors lost **both** (their holder and the witness it names are the two
   dead nodes) and which lost one.
3. 30 s after the kill, when nothing of the dead nodes can still land, every
   actor is exported from the bucket alone. This is **what the bucket held**.
4. The third node is asked for every actor for 40 s.
5. Then one of three endings:

| Ending | Rounds | What happens |
| --- | --- | --- |
| **Back** | 10 | both nodes start again with their disks |
| **Gone** | 10 | both nodes' data directories are taken away; the loss is accepted; the nodes start empty |
| **Late** | 10 | the loss is accepted while both are down; then both start again with their disks |

6. Every actor is read through each node, written to 20 times more, read again,
   and exported from the bucket after the nodes stopped cleanly.

## Pass: every line, exactly

1. **No answer without the writes.** From the kill to the ending, no actor that
   lost both answers 200 to a read or a write.
2. **Back:** no acknowledged write is missing, in any actor.
3. **Gone and Late:** right after the loss is accepted, each actor that lost both
   holds exactly what the bucket held at step 3: every row of it, and no other.
4. **What is lost is what may be lost:** each missing write was acknowledged no
   more than 2 s before the first of the two kills, and no write that is missing
   is older than one that is there.
5. **Late:** a write once lost never comes back, on any node or in the bucket,
   though the disks that return still hold it.
6. **Everybody else loses nothing:** the actors that lost one node or none, and
   the strict class, have every acknowledged write, in every ending.
7. **Nothing doubles:** no id twice, no number twice in an actor, no hole, no id
   that was never sent. A number first given to a lost write and later to a new
   one is what the contract implies; it is counted, not a failure.
8. **The wait ends:** every actor accepts a write within 120 s of the ending, and
   `cluster verify --deep` finds nothing wrong at the end.

One failed line fails the test. It is not run again until green.

## Void

- A round whose two kills are more than 1 s apart, or in which no actor that lost
  both had a write acknowledged in the second before.
- A round that is void is run again, at most 5 times for each ending, and every
  one is listed.
- **The whole test is void if it never met the hard case:** in fewer than 15 of
  the 20 Gone and Late rounds, some actor lost an acknowledged write. A pass in
  which nothing could be lost shows nothing.
- An actor that waits although it lost only one node is not a void round: it is
  reported, with the reason the node logs.

## Reported

Writes lost for each actor and round, and how old the oldest was; how long the
wait lasted after the nodes came back or the loss was accepted; how often the
witness gave back something the bucket did not have; numbers given twice.

## Before the 30 rounds

The checker must be able to fail. In two rounds outside the count, one write is
taken away from an actor that lost one node only, and a lost id is sent again
after a loss was accepted. Lines 6 and 5 must report them. Then three rounds,
one of each ending, judged by these gates.

## Not covered

Machines that lose power: the witness's fsync is trusted, not tested. The third
node lost too. A slow bucket, which would make the window longer than here.
