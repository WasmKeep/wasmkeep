# What a kill test must contain

For each minor release, write and commit the gates before the first run.
Specify the binary and machines. This page lists what each test must cover.

## Two questions, for every actor of every class

1. **Is every acknowledged write there?** Through each node, and from the bucket
   alone.
2. **Does every actor answer again?** After each death, a read and a write are
   acknowledged within 120 s, in all classes and not only in the main one; and at
   the end every actor answers through every node.

`check.py` judges durability and availability separately. An actor that
cannot be read is not counted as lost writes.

## The cells

| Cell | What it finds | How |
| --- | --- | --- |
| **Many deaths** | what a takeover under load loses | 2 h, a node killed every 180 s in turn, 39 kills |
| **Old tenures, short history** | what only goes wrong once the history from the start of a tenure has been collected | `--history-retention-secs 300`; each node is left alone for at least 900 s before it is killed; every node killed twice |
| **Old tenures, as shipped** | the same with the settings people have | the default retention (an hour); no node killed for 75 minutes, then each node once, 10 minutes apart |
| **Apps that begin with this version** | scheduled jobs, encryption of files and state from the first write, and limits per app | `apps.sh` runs two apps that differ only in `--encrypt`, 12 kills, 180 s apart ([gates](../results/2026-12-29-v0.26.0-kill-test/gates.md#apps-that-begin-with-026)) |
| **A node and its witness** | what a double loss gives up | 30 rounds of `pairs.py` for the [full test](#what-a-minor-release-needs-again) |
| **Paused owner** | whether the former owner can acknowledge after takeover | `live.py paused`, four stops under ledger load, one with uploads in flight |
| **Moving clock** | what a step or drift changes for owners and alarms | `live.py clock`, one process only, with the driver's clock left alone |
| **Six nodes** | who takes the actors of one node, and what survives two deaths on one machine | one run of `tenures.sh RUN_DIR six` on the released binary and a real bucket |
| **Gated answers** | what left an actor before its owner died | `gated.py`, 40 minutes, nine kills |
| **The bucket stops under gated answers** | how much memory the answers take that wait for the bucket, and whether each ends as it should | `trouble.py`, five troubles of a minute, 15 minutes at most |

**A node and its witness runs alone**, with no other cell on the same servers or bucket. How
many writes it loses depends on how fast the uploads are, so a run beside another cell cannot be
compared with one alone. If it has to share, its results page says so.

Killing each node every nine minutes cannot test what happens when an
actor stays on one node longer than the bucket keeps its history.

### Old tenures: what makes the cell valid

- All three write modes, `strict`, `batched` and `peer-held`, and both ownership
  record formats: a strict and a batched class in the app with the recorded head
  too, not only in the other one.
- A third of the actors write steadily, once a second; a third write the same but
  pause for 30 s every 3 minutes; a third pause once, at half of the tenure. Steady
  writes alone may leave no opportunity for a snapshot and collection.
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

## Gated answers: the gates

Before 0.31, on the candidate, three machines and a fresh bucket prefix.
One app with recorded heads, floor 0.31 and `writes = "gated"`. Give each
of four ledgers 32 callers that write again as soon as they hear back. Give
20 others one caller each, once a second. Send each id just once. Some
of the latter writes send their number and id on a socket, some call another
ledger that records the pair, some tell an HTTP listener on the driver.
Each takes its own way out first, before answering the caller.

- Kill a, b and c in turn, three times round, at equal intervals with
  one interval left at the end. Keep writing through the survivors.
  Leave the dead node down for 30 s. Require SIGKILL, a ready restart
  and three clean final exits. On the short trial, four minutes, once round.
- **Void** unless at least half the kills (rounded up, at least two)
  found `wasmkeep_gated_answers` positive on the victim just before the
  signal. Require evidence from all three other ways out as well as the
  answers. A loss fails even a trial that missed the gate.
- **Within 120 s** every request ends in an answer or an error. After
  each kill every ledger answers a read and takes a new write within
  120 s and before the next kill.
- **Every number told stands**, even if the caller got nothing. Check
  each recovery, the bucket at the end of load, each route and the
  stopped bucket, including the further writes through all three routes.
  Compare the receiving ledger's own rows with the sender's. An id with
  no answer or an unknown outcome and no other report may be there or
  absent. No id twice, no unsent id, no hole, no change of number.
  Require deep verification.
- Report acknowledgements per second for each ledger and answers per
  segment upload across the nodes, counting each process up to its last
  sample. Neither rate decides the verdict.

## The bucket stops under gated answers: the gates

The cell `trouble`, `trouble.py`, judged by `trouble_check.py`. A node holds each answer of a class with
`writes = "gated"` in memory until the bucket has the write behind it. So when the bucket stops, answers pile up.

**The load.** Three nodes, one app. 210 gated ledgers with four callers each that write again as soon as they
hear back. 120 gated actors with six callers each, whose answers are 200, 400 and 800 KiB. Each such caller
asks every 5 s, so that the network carries it. Together they want to hold more than a node's limit. 30 ledgers
of a strict class beside them, for comparison. A reader on each node reads the end of one ledger after the other.

**A round.** `uploads.py` stands before each node's bucket. For 60 s it stops every write of an actor, segments
and snapshots, on all three nodes at once. All else goes on, so the nodes keep their leases. Three rounds in
which these writes **hang**: in two, one that its node no longer waits for is lost, in one it lands late. One in
which each **fails** at once with a `503`. One in which they hang and node b is **killed** after 30 s; it starts
again when the bucket does. After each round every actor is waited for, and a new actor is started through each node.

With `--short`, for one machine: one round of each kind, of 28 s. A node gives an upload up after about 21 s.

**Pass:**

1. No acknowledged write is missing, in the bucket when the load ends, through each node, and in the bucket once
   all have stopped. The large answers are only counted: their number tells no write from another.
2. No answer before its write. While the relays stop everything, no write sent after they began may be
   acknowledged, and no reader may be told of it. This needs no kill, and it also judges the strict class.
   What a reader was told is in every later reading.
3. Every request ends within 120 s. A connection may break without an answer only on the node that was killed.
   A gated request that met a trouble ends with its answer, with "unknown", or with a `503` that says it did
   not run. What such a `503` says is true.
4. After each round each node acknowledges a gated write sent after it, within **60 s**, and every actor within
   **120 s**. No node is restarted but the killed one.
5. The ledgers have no hole, no id twice and no id never sent. Every actor takes one more write through each
   node. Clean stops and deep verification.
6. With `--bound BYTES`: no sample of a node shows more bytes held. Without it the most is only reported, since
   0.32 has no true bound: the events that already run still add their answers.

**Void** unless, in every round and on every node, the relay stopped writes and the node still held 8 MiB
of answers or more 2 s after that or later (an upload that goes well is over by then), and at least 300 actors were in
memory, all nodes together, just before every round. Also void if a node gave answers up because its own lease ran out
in a trouble, if the samples of a node have a gap of 5 s there, or if a round is missing or short.

**Reported** for each round and node: the most bytes and answers held, resident memory, the writes stopped, the
answers that became "unknown" and why, what became of the requests, and the time to the first answer. For each
node over the whole run: resident memory before the first round, the most in a sample, and the most that the
kernel saw. `wasmkeep_gated_room_bytes` too, if the node has it.

The cell does not stop the whole bucket. Then the leases would run out as well, and a node gives its answers up
with its lease, sooner than after a failed upload.

## Six nodes: the gates

One fresh prefix, both apps on all six processes, a and b on one machine,
c and d on another, e and f on the third. Write once a second to six ledgers
of each strict and batched class and 48 of the peer-held class, so that some
almost surely have both copies on one machine. At 600 s
kill a. At 960 s kill c and d together. Each time, start the dead nodes
after 60 s with their own data directories. At 1320 s do the usual end.
The short local trial has the same gates, with shorter waits.

- Keep each actor's owner and named witness just before each death.
  Require actors of all three modes on each victim and a named witness
  among its peer-held actors. Count the actors with both copies on the
  machine that dies. Require at least one, or the trial missed that case.
  While a is down, read ownership again and report how
  many of the five survivors took some and how many each took.
  [Placement](../../docs/operate/failover-and-scaling.md#how-it-scales) promises
  no minimum number of takers.
- Require the three SIGKILL exits, the two on the same machine within
  one second, all three starts ready, no unasked exit and six clean final
  exits. After **each** fault every actor of every class must acknowledge
  a write sent after the deaths, within 120 s of the first kill and before
  the next fault. Count from the driver's clock, including retries.
- Every acknowledged id exactly once with its number, no gaps, repeats or
  unsent ids. Require every actor through all six routes, one further write
  through each and everything in the stopped bucket. Require the first
  bucket read too, allowing only a trailing run still to upload in peer-held.
  Strict and batched lose nothing. Even when owner and witness die together
  a takeover must wait for the witness and recover its writes. Fail if
  a new write to such an actor succeeds while both are down. Only **permanent**
  loss of both copies before upload risks the outstanding tail (at most
  4 MiB and 2 s per actor, measured ahead of the bucket). We neither wipe
  a store nor accept loss, so excuse no missing id after recovery
  ([promise](../../docs/build/what-saved-means.md), [wait](../../docs/operate/cluster-operations.md#an-actor-that-waits-for-its-witness)).
- Require deep verification, both apps going by their ownership records on
  all six nodes and readable final metrics from each (`rule.py`).

## A live owner: the gates

[Run both cells](README.md). Use a new app on a fresh prefix for each cell, the
default lease (10 s, 2 s safety, 5 s grace), no placement, three nodes. Each
round starts new strict, batched and peer-held ledgers on a. Send distinct
durable ids through a and b, even during the fault. Keep the client of a
waiting across a stop. Count a 200 with its number, by the answering
`x-wasmkeep-node`, including replies to earlier requests. A forward is
credited to its owner. Sample ownership independently and require a named
witness on the peer-held ledger. An acknowledgement from a after the first
peer acknowledgement or peer ownership observation fails, even on a
request sent before the stop. A final read can wake an idle actor on a
again. Accept that only with a newer generation there before the probe.

- **Paused.** SIGSTOP for 4, 11, 17 and 32 seconds, SIGCONT of the same
  process. No takeover in the first two stops. In the last two, require a
  fence and a higher generation on another node, with a durable answer
  before continuing. In the last, hold a segment PUT at the relay, see it
  held on both sides of SIGSTOP and let it land while the sender is stopped.
- **Moving clock.** Prove interception on the actual serving process first,
  by a lease dated 5 s ahead, a local warning, a peer warning and a return
  to time. Require the library mapped in that PID. Step by both signs of
  3 s, 30 s and 1 h, returning to zero between rounds. Also ramp by 100 ms
  every half second to +3 s. Record `cluster status --json` on the driver.
  Require the signed `clock_ms`, a warning naming a and the
  direction when live, a future date and lease warning when ahead, and a
  stale lease for dates more than 10 s behind. A clock warning alone does
  not stop a node. The final round combines both faults. Stop a for 20 s
  (up to 46 s to observe takeover of all three ledgers), put its clock
  back an hour before continuing it and check the time of its fence log.
  Arm a distinct alarm on a before each fault, require delivery
  and report the interval between the last observation of zero and the
  first of a firing, relative to the due time on the driver. Repeats are
  reported (delivery is at least once).

Fail either cell for any missing evidence, a number acknowledged for two ids,
an old-owner acknowledgement after observed takeover, an unreadable actor,
or a ledger mismatch (including duplicates, gaps and unsent ids). Check the
bucket, all three routes and a further write through each, then the stopped
bucket and deep verification. Only at the first bucket read, a peer-held
ledger may lack a trailing run of writes still on the witness
([contract](../../docs/protocols/witnesses.md)). Require a to serve again, restarting only
after an explained fence. Keep failures. A synthetic stale reply and a
missing alarm must each turn a passing verdict red.

## Uploads that hang: the gates

Rounds `hung` of `pairs.py`, judged by `pairs_check.py --hung N`. For a class with
`writes = "peer-held"`, a node whose uploads fail gives an actor up and keeps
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

`bench/test_pairs_check.py` breaks each condition in turn.

## What a read said stands: the gates

Rounds `told` of `pairs.py`, judged by `pairs_check.py --told N`. An upload of a dead node can
land after another node took the actor and answered a read. What that answer said must stay
([which history is the actor's](../../docs/protocols/hand-over.md#which-history-is-the-actors)).

**A round.** Twelve actors of a strict class in `kill/main` and four in `kill/held`, five
acknowledged writes each. `uploads.py` holds the uploads of the first node; each actor gets one
more write, and the node is killed with SIGKILL while they are held. The second node answers a
read of each actor, without that write; then it goes the same way, with one write of its own to each.
Now the first node's uploads land, and the third node, alone, answers a read of each actor: with the
first node's write. Then the second node's uploads land: they are of a later hold, and were built
without what the reader was told. The bucket alone is read. The two dead nodes start, the third
one is killed (even rounds) or stopped (odd ones), everything is read and written to again, the third starts,
everything is read again, the nodes stop, and the bucket is read alone.

It is about the actors whose read said the first node's write, and whose other upload the bucket
took after that answer. **Pass, each line exactly:**

1. Every later reading, through whichever node or of the bucket alone, begins with what the third
   node had answered, and nothing written before that read comes after it.
2. Every acknowledged write is there, in every reading after it.
3. Nothing is there twice: no id, no number, no hole, no id never sent, no other number than
   was acknowledged.
4. Every actor is opened by each node that is asked.
5. Every actor takes a write before the third node is back.
6. `cluster verify` ends with 0 for both apps once all nodes have stopped.
7. The metrics say why: the third node wrote the ownership record of each of these actors before
   it answered (`wasmkeep_ownership_anchors_total`), and the nodes after it left each late upload
   out (`wasmkeep_restore_late_objects_total`).

**Void,** and run again at most twice: fewer than four such actors.

In every cell `rule.py` notes all along whether each app goes by its ownership records: its
upgrade floor, its setting and the words of its nodes, and what the nodes count of it. At the
end each app must, and no sleeping actor may be one whose restore failed. In many deaths some
actors are only read after their first writes, so that a node dies that wrote nothing of them:
each answer must be the same as the first, and the ownership record written again at least once.

## Unused copies: the gates

A node removes the local database of an actor that nobody used there for a time. Beside *Old tenures, short history*, whose
nodes keep such copies for one hour, the least there is: 60 actors, 20 of each write mode, get five writes each eleven minutes
after the start, before the first kill. Then nobody uses them while the six kills go on (`unused.py`). Not earlier: a new node
removes only copies written after its removal began, ten minutes after its start.

- **Nothing is lost:** at the end each of the 60 holds exactly its five acknowledged writes, read from the bucket at once,
  through each of the three nodes, and from the bucket with every node stopped.
- **It was tried:** by the nodes' logs, the copies of at least 30 of the 60 were removed for want of use, some of each write
  mode, by at least two nodes. Copies of other actors do not count. Otherwise this part is void.
- Reported: how many copies each node removed.

## What a minor release needs again

For a minor release that changes who may write or when a write is acknowledged,
run the following tests.

1. **Many deaths, 2 h: again, always.** It is the only one with every write mode, alarms and rooms.
2. **A node and its witness: again,** 12 rounds, 4 of each ending, if the witness, takeovers or
   `accept-loss` changed; all 30 only if a record or the witness's store has a new form.
3. **Uploads that hang, and what a read said:** run six rounds `hung` and four `told` whenever you run test 2.
4. **Starts:** repeat if the start check, node lease or clean stop changed.
   Stop each node twice in a row (`stop2`) and kill it once. Check that a
   stop within 40 s of startup completes (`--soon`).
5. **Old tenures, short history: again** if collection, snapshots, restores or the removal of unused copies changed.
6. **Old tenures, as shipped, 3 h: not again.** The short one shows the same with an option.
7. **An upgrade under load** during test 1. Start each node on the previous release
   and restart it on the candidate after its first death (`node.py --later`,
   `upgrade.sh`). Then finalize both apps, and switch the one whose records carry no head.
8. The end of a cell, the tampered run and the trial on one machine: with every cell.
9. All of it on **the candidate's own file,** the one that is then published.
10. A patch release: only the cell whose part it changes.
11. **Apps that begin with this version: again** if jobs, encryption, files or the limits changed.
    Such an app cannot be in cell 1, whose nodes begin with the version before.
12. **The bucket stops under gated answers: again** if gated writes, uploads or what happens after a failed one changed.
13. Run tests 2, 3 and 11 in sequence alongside test 1. Run Starts alone.

## Not covered by any of these yet

A network cut between nodes and a bucket that is slow, or that refuses more than the
writes of actors (`relay.py` is there for both), physical power loss, operator commands during faults
(delete, restore, move) and AWS S3.

A stall of everything before one node's bucket is worth an ending of its own in `pairs.py`: a
lease that runs out leaves its owner a copy of the kept writes too.
