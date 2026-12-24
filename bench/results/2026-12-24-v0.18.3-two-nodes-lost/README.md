# An actor's node and its witness lost together, on 0.18.3

**Passed**, on 2026-12-24, by the [gates](gates.md): 30 valid rounds on three
servers and a real bucket, each killing the node of some `peer-held` actors and
the witness that held their last writes, within 26 ms of each other. What the
contract says may be lost was lost, exactly that, and nothing else.

| Ending | Rounds | Actors that lost both nodes | Acknowledged writes that only those two held | Lost |
| --- | --- | --- | --- | --- |
| **Back:** both nodes return with their disks | 10 | 40 | 477, in 32 actors | **0** |
| **Gone:** both disks lost, the loss accepted | 10 | 36 | 600, in 31 actors | **600**, as the contract says |
| **Late:** the loss accepted, then the disks return | 10 | 45 | 548, in 38 actors | **548**, as the contract says |

- **No answer without the writes.** While both nodes were dead, those actors
  refused every one of 4,599 reads and 121 writes with a 503.
- **Exactly the difference.** After the loss was accepted each actor held what the
  bucket held at that moment, row for row. In each actor the lost writes were the
  newest, and spanned at most 1.9 s; the contract says 2 s. Half of the actors
  that lost any lost 12 or fewer, the worst 49, at 25 writes a second.
- **What was given up stayed given up.** None of those 1,148 writes ever came
  back, though in Late the returning disks still held them all. After the last
  round all 496 actors were read from the bucket once more: each was exactly as at
  the end of its round.
- **Everybody else lost nothing:** 359 actors that lost one node or none, strict
  or `peer-held`. No id and no number was doubled in any reading.
- **The wait ends soon after its cause:** at most 20.5 s after the nodes were
  started again, and 20.2 s after the loss was accepted.
- 850 numbers were given to a lost write and later to a new one. That follows from
  the contract: a client told "number 57" can find another write under it.

Per round: [verdict](verdict.txt). One of 31 rounds was void (round 15: by chance
no actor had both its nodes among the two killed) and was run again, as the gates
allow; none failed. In all 20 rounds that could lose a write, some were lost. The
published binary, SHA-256
`cdd8d852cc3562fd0625c14b20e7c172f06c1e11ba8f75fb6d3bce612a6b4a87`.

## The checks can fail

Before the count, on the same servers ([verdict](verdict-trial.txt)): a write taken
away from an actor that had lost one node only was reported under line 6, and a
lost write sent again after the loss was accepted under line 5, each for that actor
alone. An earlier trial there was stopped: its clients wrote without a pause and
were waiting when the nodes died.

## What an operator sees

The data is safe, but the tools say too little. From one actor with 57 writes
acknowledged, 26 of them in the bucket and 31 only on the lost witness:

| Command, during the wait | What it said | Exit |
| --- | --- | --- |
| `cluster verify` | `The bucket is whole` | 0 |
| `cluster verify --deep --actor ...` | `history read whole`, `The actor is whole.` | 0 |
| `actor where` | `not placed` | 0 |
| `cluster status` | the two nodes `no (fenced)`; nothing about actors that wait | 0 |
| `actor export` | the only one that says it: `It carries a tail on held-b ...: writes acknowledged there may not be in this listing` | 0 |
| a client's request | `503`, `this node cannot run the actor now; retry` | |

`verify` checks that what the bucket holds can be restored, and that was so. It
does not say that 31 acknowledged writes were elsewhere, though the actor's
ownership record names the node that has them. The living node's log does say it,
and names the way out. When both disks came back, all 57 were there.

**Accepting the loss too early** is the mistake to fear, since the disks may be on
their way back. `actor accept-loss` asks nothing. It prints one line for each
actor (`gave up the writes of generation 1 that held-b (store ...) may hold`), but
not how many writes, and it cannot know; and with `--node` it takes every actor
that waits for that node, without showing the list first. An actor can go on
answering 503 for some 20 s afterwards, as if nothing had been done.

**The writes given up are still on the returned disk.** In the Late rounds all 548,
in 38 of 38 actors, were in the database file the dead node had kept, either still
in place or set aside beside it with `.replaced` in its name when that node took
the actor again. Nothing tells the operator so: the returned witness logs that its
bytes "stay on disk, where a takeover that needs them seals them", which no
takeover will. To look for them by hand, before anything else is done with that
disk: `state/TENANT/APP/actors/CLASS/NAME.db` and its neighbours in the node's data
directory, read as SQLite files from a copy.

## Not covered

- Operator commands during faults, other than the ones above: deleting, restoring
  or moving an actor while nodes die.
- Machines that lose power: the witness's fsync is trusted, not tested.
- The third node lost too, a cut network, a slow or failing bucket.
- One region, small writes, 25 a second for each actor. A `peer-held` actor written
  to without a pause is answered in about 6 ms while an upload takes about 30:
  within seconds it reaches the 2 s it may run ahead, and the next write waits, for
  more than 5 s here. That is documented; it is not a level for a hot actor.
