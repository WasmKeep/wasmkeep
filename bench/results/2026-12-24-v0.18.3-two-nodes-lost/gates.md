# An actor's node and its witness lost together: the gates

Written before any run; they do not change once a run on the servers has started.
(Two things were corrected before that. Line 4 first asked that each missing write
was acknowledged at most 2 s before the kill, which is not what the contract says.
A trial on one workstation showed it: its disk hung for some seconds, the node
stopped acknowledging after 0.23 s of writes, as it should, and those were 8 s old
when it was killed. And the clients first wrote without a pause: on the servers
the backlog reached its 2 s within seconds, the next write waited, as documented,
and nobody was writing when the nodes died.) In the
[two hours on 0.18.2](../../../docs/about/benchmarks.md#two-hours-on-0182-killing-a-node-every-three-minutes)
one node died at a time, and in 387 of 388 takeovers of `peer-held` actors the
bucket already had everything. This test kills the node and its witness
together, while writes are acknowledged that only those two hold.

## What the contract says

From [What saved means](../../../docs/build/what-saved-means.md) and
[An actor that waits for its witness](../../../docs/operate/cluster-operations.md#an-actor-that-waits-for-its-witness):

- Such an actor **waits**: 503, rather than an answer without those writes.
- If the witness comes back with its data directory, **nothing is lost**.
- If it does not, `wasmkeep actor accept-loss` ends the wait. What may be lost is
  what was acknowledged and not yet in the bucket: at most 2 s and 4 MiB of each
  actor's writes, and always the newest ones. After it the actor serves what the
  bucket holds. The 2 s are how far acknowledgements may run ahead of the bucket
  ([ADR 0046](../../../docs/adr/0046-a-write-acknowledged-once-another-node-holds-it.md),
  the backlog's bounds), not how long before the crash they were made: with an
  upload that hangs, the last writes acknowledged can be older than that.
- If the nodes come back after the loss was accepted, the writes stay lost.
- An actor that lost only its node, or only its witness, loses nothing.

## A round

Three nodes of the published 0.18.3 binary, a new set of actors each round: 12
in a `peer-held` class and 4 in a strict one, each written to by one client, 25
writes a second, each with an id of its own. That is close to what one actor can
upload (a write takes about 30 ms to reach the bucket and 6 ms to be
acknowledged), so at any moment there is likely to be a write that only the two
nodes hold.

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
4. **What is lost is what may be lost:** in each actor the missing writes are the
   newest ones, none older than one that is there, and they span at most 2 s: the
   newest of them was not sent more than 2 s after the oldest was acknowledged.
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

Writes lost for each actor and round, how old the oldest was when the nodes died,
and how far apart they were; how long the
wait lasted after the nodes came back or the loss was accepted; how often the
witness gave back something the bucket did not have; numbers given twice.

**What an operator sees**, above all in Late, which is what happens when someone
accepts the loss too early: the disks were coming back, and the writes with them.

- During the wait: what `actor where`, `cluster verify` and the third node's log
  say, and whether that tells apart a witness that is away from one that is gone.
- As the loss is accepted: every line the command prints, whether it warns or
  asks before it writes, and whether it says how much is given up.
- As the disks return: what the two nodes log and count, and whether anything
  says that writes were there and are now dropped, for which actors and how many.
- Whether the lost writes can still be found by hand: on the returned node's disk
  (its own copy of the database, or a copy set aside by a restore), and for how
  long.

Each is quoted as printed. Where the operator is told nothing, the results say so.

## Before the 30 rounds

The checker must be able to fail. In two rounds outside the count, one write is
taken away from an actor that lost one node only, and a lost id is sent again
after a loss was accepted. Lines 6 and 5 must report them. Then three rounds,
one of each ending, judged by these gates.

## Not covered

Machines that lose power: the witness's fsync is trusted, not tested. The third
node lost too. A slow bucket, which would make the window longer than here.
