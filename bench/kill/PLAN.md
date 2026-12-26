# What a kill test must contain

For 0.19 and every minor release after it. The gates of each test are still
written and committed before its first run, with the binary and the machines; this
page says what they may not leave out, and why.

## Two questions, for every actor of every class

1. **Is every acknowledged write there?** Through each node, and from the bucket
   alone.
2. **Does every actor answer again?** After each death, a read and a write are
   acknowledged within 120 s, in all classes and not only in the main one; and at
   the end every actor answers through every node.

The first alone is not enough. In a run on 0.18.4 every write was in the bucket,
`cluster verify --deep` called the bucket whole, and two `peer-held` actors were
refused by all three nodes for good (cell B of the
[slow reads](../results/2026-12-24-v0.18.3-restore-reads/gates.md)). `check.py`
judges both, apart: an actor that cannot be read is not counted as lost writes.

## The cells

| Cell | What it finds | How |
| --- | --- | --- |
| **Many deaths** | what a takeover under load loses | 2 h, a node killed every 180 s in turn, 39 kills, as on 0.4.2, 0.6.0 and 0.18.2 |
| **Old tenures, short history** | what only goes wrong once the history from the start of a tenure has been collected | `--history-retention-secs 300`; each node is left alone for at least 900 s before it is killed; every node killed twice |
| **Old tenures, as shipped** | the same with the settings people have | the default retention (an hour); no node killed for 75 minutes, then each node once, 10 minutes apart |
| **A node and its witness** | what a double loss gives up | 30 rounds of `pairs.py` ([gates](../results/2026-12-24-v0.18.3-two-nodes-lost/gates.md)) |

In the runs up to 0.18.4 each node died every 9 minutes. No node held an actor for
as long as the history is kept, so nothing that needs an old tenure could show.

### Old tenures: what makes the cell valid

- All three write modes, `strict`, `batched` and `peer-held`, and both ownership
  record formats: a strict and a batched class in the app with the recorded head
  too, not only in the other one.
- A third of the actors write steadily, once a second; a third write the same but
  pause for 30 s every 3 minutes; a third pause once, at half of the tenure. Steady
  writes are not enough: on 0.18.4 a `peer-held` actor hardly ever takes a snapshot
  while they last, so nothing of its history is collected, and a first attempt at
  this cell found nothing for that reason.
- **Shown, not assumed:** just before each kill, the listing of the history of every
  actor on that node is kept. The kill counts for an actor only if its tenure is
  older than the retention, a snapshot was taken in it **and** no object of the first
  minute of that tenure is left. At least 10 actors of each mode at each kill, or
  the cell is void.
- **Reported for every restore:** how many segments it replayed. More than 64 in any
  mode is a finding.
- Half of the actors get a write in the first second of their tenure and half only
  after ten seconds: what an ownership record says of the head depends on it.
- A clean stop of a node once, after the same wait, beside the kills: the two take
  different ways.
- With `peer-held`, one witness is killed and comes back in the middle of a tenure,
  so that its owner writes the record again long after it began.

### The end of every cell

1. Load stops; the bucket is read at once.
2. Every actor is asked through each node, a read **and** one more write.
3. The nodes stop; the bucket is read again; `cluster verify --deep`.
4. Whatever `verify` calls whole must have answered in step 2. If not, that is a
   failure of its own.

## Not covered by any of these yet

A network cut between nodes and a bucket that is slow or refuses (`relay.py` is
there for both), machines instead of processes, operator commands during faults
(delete, restore, move), an upgrade during the load, AWS S3.

Rounds of a node and its witness with uploads that hang on purpose need two things:

- **a relay before one node's bucket that reads requests** (it ends the TLS under the bucket's
  name) and holds only `PUT .../wal/...`: `relay.py` cannot tell them apart, and a stall of
  everything ends the node's lease after 8 s, before its uploads give up after about 21 s;
- **a new ending in `pairs.py`:** hold the owner's uploads, kill the witness alone, let go once
  the owner gave the actors up; `pairs_check.py` then wants every acknowledged write served
  before the witness is back, and none that was answered with an error. The stall of
  everything is worth an ending of its own: a lease that runs out leaves a copy too.
