# Why a restore's read gets slower: the plan

Written before any run. In the
[two hours on 0.18.2](../../../docs/about/benchmarks.md#two-hours-on-0182-killing-a-node-every-three-minutes)
one read of a restore took 34 ms at the first kill and about 90 ms after an
hour, and failovers went from 16 to 22 s. This is a measurement, not a pass or
fail test. It ends in one sentence that names the cause: the bucket, the link,
the CPU limit, or the node itself.

The queue for the node's 32 restore reads is not a candidate for the 90 ms:
`wasmkeep_restore_read_seconds` starts once a read has its slot. The queue
multiplies whatever a read costs, so it is measured beside it.

## The cells

The published binary (0.18.3 when this was written; it runs on 0.18.4, beside a live
service that by then serves a second, small app), the servers, limits, load and kills of the run on
0.18.2 (`bench/kill/run.sh`), 50 minutes and 15 kills each, on a new bucket
prefix and empty disks each time.

| Cell | What differs |
| --- | --- |
| A1 | nothing: does the slowdown come back? |
| B | `--history-retention-secs 300` in place of 3,600 |
| A2 | nothing again: was it the hour of the day? |
| C | only if the table below points at the CPU: no CPU limit on the nodes |

B changes two things that cannot be parted: histories stay short, so a listing
is one page instead of six to thirteen, and collection starts deleting after 5
minutes instead of an hour.

A fourth cell was added after A1 was read and while B ran, before it started
itself. It is **exploration**, not one of the cells judged by the table:

| Cell | What differs |
| --- | --- |
| D | as A; P2 and P3 are replaced by P6, below |

In A1 the node's reads went from 29 ms at the first kill to 126 ms at the tenth and
back to about 50 from the eleventh on, while no probe moved. By the rule below that
is "not slower", since "late" is the last five kills; the rule stays as it is. But
it showed what no probe does: read many objects at once that nobody has read before,
as a takeover does. **P6** does: the node's client in a process of its own, not
limited, 24 reads in flight, up to 2,400 of them, each of another object of the
harness's actors and never the same on two servers, once during each takeover and once between two kills (110 s after a death).

- P6 slow between the kills as well as during them, when the node is slow: the
  bucket, for many unread objects at once, whoever asks.
- P6 slow only during the takeovers: the load of the takeover itself, on the bucket
  or the link.
- P6 fast while the node is slow at the same moment: the node.

## Measured beside the node, each second, on all three servers

- **Five probes**, each a process of its own, all sending small GETs:
  P1 to P3 one object of 1.2 KB, the average size of a history object.

  | Probe | Client | CPU | In flight |
  | --- | --- | --- | --- |
  | P1 | one connection kept open | not limited | 1, five a second |
  | P2 | the node's own bucket client and pool | not limited | 24, for 10 s from 15 s after each kill, and the same once between kills |
  | P3 | as P2 | inside the node's CPU limit | as P2 |
  | P4 | as P1 | not limited | 1, on a real object of a busy actor's history |
  | P5 | as P1 | not limited | 1, each object of that history once, in the order written |

  P5 was added after a trial of 7 minutes and before any cell. In that trial a
  restore's read took 28 ms while P1 to P4 took 9 to 10 at the same moment. But
  those four read one object over and over, and a restore reads each object once:
  a bucket slower on objects it has not served before would have been taken for
  the node.

  24 is what one of two apps can have of the 32 slots, by the documented shares.
  P2 and P3 take turns, one kill each, so that they do not load each other.
- **Plain `curl`, and the same through a relay** (added before any run): each
  second two `curl` fetch one object of 1.2 KB at the same moment, each on a new
  connection, one straight to the bucket and one through `bench/kill/relay.py` on
  the same machine. No code of ours is in the first, and only the copying of bytes
  in the second. `curl` tells the connection, the TLS and the answer apart. They
  are read as P1 is: `curl` slower when P1 is slower confirms that it is not our
  client; `curl` through the relay slower alone would be the machine's own work.
- **CPU:** the node's `nr_throttled` and `throttled_usec`, its CPU time, and the
  machine's steal.
- **Connections:** how many the node has open to the bucket, how many it opened
  since the last second, and the round trip and resends the kernel reports.
- **The node's metrics page:** restore reads (count and sum), listings, requests
  by kind, collection's deletes.

The probes add at most 24 GETs at a time for 10 s. Their own weight is checked
in A1: at every third kill none but P1 runs.

## How it is read

The generator runs on the first server, so nodes b and c are judged and a is
only reported. "Early" is kills 2 to 4, "late" the last five. "Slower" means
that the late median is at least 1.5 times the early one.

| What is seen | The sentence |
| --- | --- |
| A1's restore reads are not slower | Not reproduced; no cause is named |
| P1 slower too, the kernel's round trip as well | The link |
| P1 slower too, the round trip not | The bucket, for everybody |
| P1 not slower, P4 slower | The bucket, for keys with a long history beside them |
| P1 and P4 not slower, P5 slower | The bucket, for objects nobody has read before |
| P1 and P2 not slower, P3 slower, and time throttled grows | The CPU limit; cell C must confirm it |
| P1 not slower, P2 and P3 slower alike | The bucket or the link under many reads at once |
| No probe slower, the node's reads slower | The node: its pool if it opens connections during a takeover, its own work otherwise |

And from B against both A cells: if B's reads are not slower late while both
A's are, the length of the history (or its deletes) is what brings it on,
whichever row above says where it is felt. If A1 and A2 disagree on "slower",
the night decided and B proves nothing.

If two rows fit, or none, that is the answer, and it is written so.

## Void

A probe that failed or was throttled where it must not be; fewer than 15 kills;
P1 slower at the kills where other probes run than at those where they do not
(the probes disturb what they measure); a node stopped by itself. The durable
writes are checked as in the kill test, and a lost one stops everything.
