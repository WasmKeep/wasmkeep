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
| **Apps that begin with this version** | what only an app on the new floor can use: scheduled jobs, files and state encrypted from the first write, the operator's limits | `apps.sh`, from 0.26: two apps that differ only in `--encrypt`, 12 kills, 180 s apart ([gates](../results/2026-12-29-v0.26.0-kill-test/gates.md#apps-that-begin-with-026)) |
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

## Uploads that hang: the gates

Rounds `hung` of `pairs.py`, judged by `pairs_check.py --hung N`. For classes with
`writes = "peer-held"`, from 0.20: a node whose uploads fail gives an actor up and keeps
what it had acknowledged, so that it needs no witness to serve the actor again
([why](../../docs/protocols/witnesses.md)). Written before any run that counts.

**A round.** `uploads.py` stands before each node's bucket. After 20 s of writes it holds
every upload of a segment of one node, and only those: that node goes on renewing its lease.
0.8 s later, in every other pair of rounds 4.8 s, when the backlog is at its bound, the
witness of some of its actors is killed with SIGKILL. The uploads hang for 36 s; the node
gives one up after about 21. The bucket alone is read, then the relay lets go. In even
rounds an upload that its node no longer waits for is lost, in odd ones it lands late. Every
`peer-held` actor is asked for, half of them through the third node, with the witness still
dead. Everything is read and written to again, the witness starts, everything is read
again, the nodes stop, and the bucket is read alone.

It is about the actors that the node had with the killed node as their witness, that it gave
up, and of which the bucket lacked an acknowledged write when the relay let go. **Pass, each
line exactly:**

1. Each of them answers within **60 s** of the relay letting go, through whichever node it is
   asked, its witness dead. The owner tries every 15 s, and a second later twice more if
   another node just had the actor, so 60 s is three such rounds lost and one won, with a
   slow bucket. How long each took is reported, and through which node.
2. Every acknowledged write of theirs is there, in that first answer and in every reading.
3. No write of theirs that was answered with an error is there, in any reading. (Of another
   actor it may be: its outcome is unknown, as documented. Of these the upload that hung is
   of an acknowledged write, so none is excused.)
4. Nothing is there twice: no id, no number, no hole, no id never sent, no other number than
   was acknowledged.
5. No other actor lacks an acknowledged write, the strict class included.
6. Every actor is read, and takes a write before the witness is back.
7. `cluster verify` ends with 0 once all nodes have stopped.

**Void,** and run again at most twice: the node with the hanging uploads was not ready at any
look, four a second, or missed two lease writes, so that its lease may have run out; no
upload was held; no actor of the kind above; none of them with a write that was answered with
an error. At least 6 valid rounds, one after the other, so that both kinds of kill and of
upload come with each other.

A line can fail: `bench/test_pairs_check.py` breaks each in turn. And in rounds on one
machine, with moto as the bucket: a build of `main` without the copy failed line 1 for all 11
such actors of two rounds, none of which answered in 90 s. The first build with it failed it
for one of 5, asked through the third node, whose own tries had been in the owner's way: 70.8 s.
That was corrected before any release. After it 6 rounds passed: 34 such actors, each
answered within 9.3 s, in the median 1.4 s asked through their node and 4.9 s through the third.

## What a minor release needs again

The cells of [0.19.0](../results/2026-12-25-v0.19.0-kill-test/README.md), for a minor release
that changes who may write or when a write is acknowledged:

1. **Many deaths, 2 h: again, always.** It is the only one with every write mode, alarms and rooms.
2. **A node and its witness: again,** 12 rounds, 4 of each ending, if the witness, takeovers or
   `accept-loss` changed; all 30 only if a record or the witness's store has a new form.
3. **Uploads that hang: 6 rounds,** new in 0.20, and after that with 2.
4. **Starts: again only if** the start check, the node lease or a clean stop changed. In 0.20
   words and counters did, not the wait: a short one, one stop and one kill of each node. From
   0.26 each node is stopped twice in a row (`stop2`): from 0.21 to 0.25 a stop within 40 s of a
   start was never complete, and no cell looked (`--soon`).
5. **Old tenures, short history: again** if collection, snapshots or restores changed.
6. **Old tenures, as shipped, 3 h: not again.** The short one shows the same with an option.
7. **An upgrade under load** from the last release: with 1, from 0.21. The nodes begin with the
   version before and come back as this one after their first death (`node.py --later`,
   `upgrade.sh`), and both apps are finalized then.
8. The end of a cell, the tampered run and the trial on one machine: with every cell.
9. All of it on **the candidate's own file,** the one that is then published.
10. A patch release: only the cell whose part it changes.
11. **Apps that begin with this version: again** if jobs, encryption, files or the limits changed.
    Such an app cannot be in cell 1, whose nodes begin with the version before.
12. **Side by side,** from 0.26: 2, 3 and 11 one after another beside 1. The machines were at
    least 79 % idle in 0.25.0. Starts stays alone.

## Not covered by any of these yet

A network cut between nodes and a bucket that is slow or refuses (`relay.py` is
there for both), machines instead of processes, operator commands during faults
(delete, restore, move), an upgrade during the load, AWS S3.

A stall of everything before one node's bucket is worth an ending of its own in `pairs.py`: a
lease that runs out leaves its owner a copy of the kept writes too.
