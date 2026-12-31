# What saved means

Decide what your caller may rely on before sending "saved". A successful
SQL statement, a durable write and a response received by the client are
different points. This guide describes today's behavior, including `flush` and batched plain writes, both under
[ADR 0034](adr/0034-batched-plain-writes.md), writes held by a peer
([ADR 0046](adr/0046-a-write-acknowledged-once-another-node-holds-it.md)), and
[gated writes](#opt-in-to-gated-writes), where `exec-durable` returns before the bucket has the write and
the node holds back what leaves the actor instead.

## Choose the acknowledgement

| Your task | Use today | What success means |
| --- | --- | --- |
| Keep replaceable state, such as a cursor or a regenerable draft | Plain `exec` | Committed locally; it may be lost on failure |
| Tell a caller an order or edit is saved | `exec-durable` before the response | Durable in this actor's storage. In a [gated class](#opt-in-to-gated-writes): committed here, and the response is held until it is durable |
| Save several related changes together | `exec("BEGIN")`, statements with `exec`, then `exec-durable("COMMIT")` | The whole transaction is durable |
| Make earlier committed writes durable without another SQL statement | `storage.flush` | Every write this actor committed before the call is durable |

An event is not an implicit transaction. Outside `BEGIN` ... `COMMIT`,
each statement commits separately. A trap rolls back a transaction still
open, not statements already committed. A successful durable call covers
the writes through that call, not writes made later in the event.

## Know where the durable copy lives

**A standalone node, without a bucket:** plain `exec` commits to local
SQLite without waiting for an fsync. `exec-durable` waits for local
fsync. Losing the machine's storage still loses that copy; there is no
other node to restore it from.

**A strict class with a bucket:** this is cluster storage even if there is only
one node. `exec-durable` returns success after the write reaches the
bucket while the node still holds the actor. The bucket is the durable
copy; the node does not also fsync the write locally. Recovery checks
local state against the bucket and restores it when needed. Restart on
the same bucket and prefix. See [Replication](cluster.md#replication).

**What a read answered stays true** through a crash of the node that restored the actor from the
bucket. A crashed node can leave an upload on its way that lands much later. Once another node has taken the actor
without it, the actor's ownership record says so before any of its code runs, and the late upload never becomes
part of the history ([how](protocols/hand-over.md#which-history-is-the-actors)). This holds once the
[upgrade floor](cluster-upgrades.md#versions-the-upgrade-floor-and-finalize) is at least 0.28,
the app [records heads](#enabling-the-recorded-head-format) and every live node announces
`history-by-record`. It is about what was in the bucket. A read that answers with a plain
write that is not uploaded yet can still be taken back.

In strict mode, plain `exec` returns after the local commit. At the end of
the event, the host uploads its committed changes and waits before
starting the actor's next event. An HTTP response or a socket message
can leave before that upload. Neither a successful plain call nor a
response based on it is a durable acknowledgement. Switching to plain
writes does not remove today's wait between writing events.

## Save before answering

Suppose each new entry in a ledger gets a number. A caller sends a list
of entry IDs. Check the whole list before writing. Keep the IDs unique
within the list. Store each ID with its number in the same row.

Both examples use this table and this statement, called `INSERT` in the
code. Bind the entry ID to `?`. A repeat keeps its original number.

```sql
CREATE TABLE ops (seq INTEGER NOT NULL UNIQUE, id TEXT NOT NULL UNIQUE);

INSERT INTO ops (seq, id)
SELECT COALESCE(MAX(seq), 0) + 1, ? FROM ops WHERE true
ON CONFLICT (id) DO UPDATE SET seq = seq;
```

**Rust.** Use `params` and `storage` from `wasmkeep_sdk`.

```rust
fn save_batch(ids: &[&str]) -> Result<(), storage::SqlError> {
    storage::exec("BEGIN", &[])?;
    for &id in ids {
        if let Err(error) = storage::exec(INSERT, &params![id]) {
            let _ = storage::exec("ROLLBACK", &[]);
            return Err(error);
        }
    }
    storage::exec_durable("COMMIT", &[])?;
    Ok(())
}
```

This is the [ledger guest](../bench/ledger/src/lib.rs). Its Cargo test
checks the input limits. The [local run](../bench/hot.py) loads the
compiled Wasm and checks the numbers after a retry in reverse order.
It also checks a list with both old and new IDs.

**TypeScript.** Import `storage` from `@wasmkeep/sdk`. The calls are
synchronous.

```ts
function saveBatch(ids: string[]): void {
  storage.exec("BEGIN");
  try {
    for (const id of ids) storage.exec(INSERT, id);
    storage.execDurable("COMMIT");
  } catch (error) {
    try { storage.exec("ROLLBACK"); } catch { /* may have committed */ }
    throw error;
  }
}
```

Run `npm test -- ledger-batch` in `sdks/typescript`. It compiles the
[example](../sdks/typescript/test/ledger-batch.test.ts) and runs it
against SQLite. The test counts durable calls. It checks a retry and a
failure partway through a list. It does not test a bucket.

Keep the transaction in one event. Use plain `exec` for the changes.
Inside a transaction only `COMMIT` or `END` can use the durable call.
On a statement error, roll back and fail the list. A rollback cannot undo
a commit that already took effect.

Only after success, look up each number by ID and answer the whole list.
Wait even before sending HTTP headers or a socket message that implies
success. The answer covers every entry through that commit. It says
nothing about later changes or calls to other services. A plain commit
followed by a flush can make earlier commits durable. It cannot turn
separate commits into one transaction.

The names in the [API reference](reference/api.md#exec-durable) for the
same final call are below. Pass `COMMIT` as the SQL with no parameters.

| Language | Durable call |
| --- | --- |
| Python | `storage.exec_durable` |
| Go | `wasmkeep.ExecDurable` |
| C | `wk_exec_durable` |
| Zig | `wk.execDurable` |

## Locate the failure

| Failure point | What the caller can conclude |
| --- | --- |
| Before a transaction commits | Its uncommitted changes are rolled back; earlier commits or outside effects are separate |
| After plain commit, before fsync or cluster upload | Local state changed, but recovery may lose it, even if the client got a response |
| During a durable call, with an error or a lost connection | The outcome may be unknown: commit, upload or fsync may have happened |
| After durable success, before the client receives the answer | The write is durable, but the client does not know it |
| After the client receives a response sent after durable success | The actor's write is durable; this says nothing about later writes or another service's work |

In a cluster, an upload failure makes the node give up the actor; a later
event restores what the bucket holds. A failed upload is not proof that
the write is absent. Do not catch a storage `internal` error and answer
"saved", or retry the operation inside that same event.

An HTTP timeout, broken connection, `503` or `504`, or a failed
`actors.call`, is not a general "nothing ran" receipt. A forwarded
request may have run before its answer was lost. Reconnect, read the
operation's recorded outcome, and retry only with the same operation
identity. [Cluster failure handling](cluster.md#when-a-node-dies-what-a-caller-sees)
describes which requests wait and which are refused.

When the host itself answers for a request that may have run, it says so:
the answer carries `x-wasmkeep-outcome: unknown` and no `Retry-After`. That
is a forward written to the owner whose connection then failed, an answer
from a node no longer trusted, an answer withheld because the forwarding
node's certificate stopped being live while the request ran, an answer cut
before its first byte was sent, a `504` after the request was sent, a
`500 actor error` for an event that ended with no response (cut by its wall
or a lease lapse, or a trap), and a `500 internal error` for a bug of the
node, which it logs as an error. A durable write in such a request may have landed. Read the outcome before repeating a
write that is not idempotent; never retry it blindly. A host `503` with
`Retry-After: 1` and no such header was refused before the actor ran (a
connection that could not be opened, ownership changing, a node that
cannot run the actor now). The guest's own answers are its own: a `503`
the actor sends, or the SDK's `unavailable` helper in a front after a
failed `actors.call`, carries neither guarantee.

A connection that closes with no answer at all says nothing. A node that
lives closes one only in these cases:

| When | Did the request run? |
| --- | --- |
| The node stops, and had not begun to read the request | No |
| The node stops, and the request still ran after the 10 s that requests under way get | It may have |
| The client had not sent the whole head of its request within 30 s | No |
| The client took nothing of a waiting answer for 60 s | It did, or part of it: the answer had begun |

The client cannot tell them apart, nor from a node that died or a network
that broke. Read the outcome before repeating a write. A node that is full
answers `503`, or lets new connections wait; it does not close them.

## Give retries an identity

An idempotency key is an application protocol, not something WasmKeep
adds to arbitrary writes. Have the client make a key before its first
attempt and keep it for retries:

1. Route every attempt to the same actor. Scope the key to the caller
   and operation so unrelated requests cannot collide.
2. In a transaction, look up that key. If it exists, verify that the
   same input came with it. Reject reuse for different work. Keep the
   recorded result for the reply. Wait for durability even on a retry.
3. Otherwise apply the changes and store the key, a payload fingerprint
   and the result in that same transaction. Make its commit durable
   before answering or sending effects based on it.
4. Keep the record for the application's retry lifetime. Deleting it
   allows an old request to run again.

In the ledger above, the ID is the entire input. The number is the
result. If the reply goes missing, send the same IDs again. A new ID
would add a new entry. For an edit, also check the content and the
expected version. An old retry must not overwrite a newer edit.

A local deduplication record does not make outbound HTTP atomic with
SQLite. For an external effect, durably record pending work, send it
with a stable key the receiver deduplicates, then record completion.
If the receiver cannot deduplicate or report the outcome, a lost answer
still needs reconciliation. Actor-to-actor calls have the same boundary.

## Make alarms safe to repeat

Alarms fire **at least once**. A handler may run again after a crash,
failure or failover; treat its scheduled work as an operation with a
stable identity. Commit local work and its completion marker together,
durably, and return without repeating it when the marker exists. Use
the same receiver-side idempotency rule for outside effects.

An alarm setting is stored with the actor's state; setting an alarm is
not itself a durable acknowledgement. If accepting a job promises that
its alarm survives, include the setting before the durable commit that
accepts the job. A later alarm setting needs its own durable point. See
[Alarms](concepts.md#alarms).

The SDK [queue pattern](kv-and-queues.md#consistency-and-failure) also
delivers at least once. Deduplicate deliveries by queue and message id;
a producer retry after an unknown send can create another message id,
so retain a business operation key in the payload too. The
[database pattern](database.md#consistency-and-failure) makes writes and
batches durable when answered, but a lost answer is still ambiguous.
Neither pattern supplies a transaction with the caller's own database.

## Flush earlier commits

`storage.flush` ([ADR 0034](adr/0034-batched-plain-writes.md)) returns
once every write this actor committed before the call is durable: in the
bucket while the hold was valid, or fsynced locally without a bucket. It
is refused with `not-allowed` inside an open transaction; use a durable
`COMMIT` there. It does not make another actor's state or an external
service's work part of the same transaction.

In the Rust SDK it is `wasmkeep_sdk::storage::flush()`, and in the
TypeScript SDK `storage.flush()`, which throws `SqlError`; in the others
`storage.flush()` (Python), `wasmkeep.Flush()` (Go), `wk_flush()` (C),
`wk.flush()` (Zig), `flush()` (D, MoonBit, Blood and Goose), with the same error kinds and
messages. A component that imports it
needs nodes that have it: a deploy is refused while a live node lacks it.
An `internal` error whose message starts `not durable: still uploading`
means the wait ran out while the upload went on (see the next section);
any other `internal` means replication stopped, so fail the request.

## Opt in to batched plain writes

Each class chooses how its plain writes reach the bucket. `strict` is the
default: an event's writes are uploaded before the actor's next event
starts. `writes = "batched"` in the class's section of `wasmkeep.toml`
(or `deploy --writes CLASS=batched`, or `serve --writes CLASS=batched` for
a class given with `--actor`) uploads them behind the events instead: the
actor runs later events while an upload is in flight, and their commits
go up together in the next segment. Without a bucket, this mode changes
nothing. See [the project file](project-file.md).

What each call means in a batched class:

- Plain `exec`: committed locally and answered at once. Its upload
  follows, so it is the one that can be lost. Several completed events
  can be lost when the node dies, later events can have read and
  broadcast state that a new owner never sees, reads can go backwards
  after a failover, and locally allocated sequence numbers can be handed
  out again. A node's death loses the segment in flight plus the
  commits not yet captured: about two upload round trips after the end
  of the event that wrote, with a healthy bucket (an event that runs
  long keeps its own writes local until it ends or flushes, and no
  longer those of the events before it), up to `--max-unsent-age` (500 ms by default) plus
  two events after a bucket stalls. In the soak's 2 h and 39 kills, 785 of
  1,237,008 acknowledged plain writes were lost in aggregate (evidence, not
  a proof of that bound), and no durable write
  ([strict](../bench/results/2026-11-16-57b76c2-soak-ovh-bhs-3vps-2h-strict-57b76c2.csv) and [batched](../bench/results/2026-11-16-57b76c2-soak-ovh-bhs-3vps-2h-batched-57b76c2-batched.csv)). `--max-unsent-age` is
  backpressure checked at event boundaries, not a promise to save within
  that time.
- `exec-durable` and `flush`: keep their guarantee. Success means the
  writes are in the bucket, at the cost of up to one more round trip. They
  can instead report `internal` with `not durable: still uploading`: the
  wait ended, but the writes stayed local and can become durable later.
  That is an unknown outcome, not permission to answer success or retry
  blindly.
- A drain, a move, hibernation and a clean stop flush first and lose
  nothing with a healthy bucket.

In a strict class, plain `exec` loses at most the one event uploading
when the node dies, and `exec-durable` is as before.

## Opt in to gated writes

In a class with `writes = "gated"` (or `deploy --writes CLASS=gated`), **`exec-durable` returns before the
bucket has the write.** It returns once the write is committed on the node, as plain `exec` does. The node
instead holds back everything that leaves the actor until the bucket has the writes behind it: the answer to
the caller, a call to another actor, a request to an outside service, a message on a socket, a file, a call on
a connector. So nobody outside the actor learns of a write that can still be lost, and the actor does not stand
still for each upload: it runs the next events meanwhile, and their commits share uploads. This is a preview,
for clusters from 0.31 ([ADR 0067](adr/0067-answers-held-until-their-write-is-durable.md)).

The same code runs in every mode, and a class needs no rebuild. What changes is the moment when the bucket has
the write: in the other modes before `exec-durable` returns, here before anybody is told. Code that must know
that the bucket has a write, at a point inside the event, calls `storage.flush`.

### Which mode to take

| Mode | The answer of an event with `exec-durable` leaves after | With a plain `exec` | What a caller was told can be lost | Take it when |
| --- | --- | --- | --- | --- |
| `strict` (the default) | Its own upload; the actor waits | At once; its upload ends the event | After a plain `exec` only | Writes to one actor are few, or you have not measured |
| `peer-held` | A second node holds it; the actor waits | At once | After a plain `exec`; a durable write only if both nodes are lost before its upload lands | The bucket is slow and the nodes are near each other |
| `batched` | Its own upload; the actor waits | At once; uploads follow behind the events | After a plain `exec`: several events' worth | Plain writes are most of the load and the app can repair their loss |
| `gated` | An upload that it shares with the events around it; the actor goes on | After the same upload | Nothing | Many callers write to one actor, each must not be told "saved" too early, and the actor seldom calls out |

With eight callers that wait for their answers and an upload of 100 ms, a `strict` actor took 11 durable
writes a second and each waited about 800 ms; `gated`, 40 a second at about 200 ms (two nodes in one process,
a debug build; a measurement of one case, not a promise). A caller alone gains nothing: its answer waits for
one upload in both.

### What each call means in a gated class

- `exec` and `exec-durable`: they return at once, when the write is committed on this node. Later events see the row.
  Nothing that this event or a later one sends leaves before the row is in the bucket. Neither call reports a
  failed upload any more, since it returned before it.
- `storage.flush`: unchanged, so it still waits. It returns once the bucket has every write committed before
  the call, and no other event of the actor runs while it waits.
- The answer, of a read too: held until the bucket has every write it can speak of. A read that follows a
  write waits for that write. Answers leave in the order in which the actor gave them.
- Everything else that leaves (`actors.call`, an outbound request, `websockets.send`, files, the connectors):
  the event waits in the call until the bucket has the actor's writes, then the call goes on. It costs one
  round trip to the bucket when something was written since the last one, and nothing otherwise.
- `delete-self-durable`, a drain, a move, hibernation and a clean stop: as in a batched class. They wait for
  the bucket first, and every held answer goes out.

### What a user of the mode must know

The node holds back what it sees leave. These it cannot do for you:

1. **Do not read `ok` from `exec-durable` as "in the bucket".** It means: committed here, and told to nobody
   before it is durable. If your code hands a row to somebody by a way that the node does not see, call
   `storage.flush` first.
2. **Commit before you call out.** A call, an outbound request, a socket message, a file or a connector call
   inside an open transaction ends the event with an error, and nothing is sent: an open transaction cannot
   be made durable. The same holds for a transaction that is left open while the body of an outbound request
   of your own is still being written: finish the body first, or commit first. A class that ran `batched` or
   `strict` meets this only when it runs, so look for calls between `BEGIN` and `COMMIT` before you switch.
3. **A log line goes out at once.** What the guest prints, traces or counts can name a write that is then
   lost.
4. **A held answer that cannot be told is "unknown", not "not run".** When an upload fails or the node loses
   the actor, the caller gets `503` with `x-wasmkeep-outcome: unknown` in place of your answer; an actor that
   called reads it as an error of the call. The write may or may not be kept. A caller that sends it again
   must make it [safe to run twice](#give-retries-an-identity).
5. **An event that calls out each time gains nothing.** Each such call waits for the bucket as a `strict`
   event does. The mode pays for actors that mostly write and answer.
6. **What leaves in the same event as `delete-self`** can leave before the delete is recorded, which comes after
   the event: an answer set before it, and every call or message, also one made after it. An answer set after it
   waits for the delete. Before a call or a message that says "deleted", use `delete-self-durable`.
7. **Commit before you stream a large answer.** An answer's body has 1 MiB of room while it waits; past
   that your write waits, and with it your event, against its time limit. A body that reaches 1 MiB while its
   answer waits for a transaction that is still open cannot leave before the commit, which cannot come while
   your write waits. It is refused at once: your write fails, and the caller gets `500`, or a body that
   breaks off if the head had left. The node's log, and the error that a calling actor reads, say "Commit
   before you stream."
8. **Clocks and random numbers are not held.** Only what leaves is. Two answers of one actor leave in the
   order of what they can speak of, which is not always the order in which their events ended.
9. **An operator's look reads the bucket.** `inspect`, `actor sql`, `actor export`, the change feed and a
   backup show the actor as the bucket has it. A write that a node has committed and not uploaded yet is not
   yet in the bucket, and they lack it for that moment.

A held answer waits without a clock of its own: it ends with its upload or the one after it. Behind a slow
bucket the answers queue. When an event ends with 1,024 answers or 4 MiB held for its actor, or 64 MiB for the
node, the actor's next event waits. The bounds are looked at only then, so what is under way can pass them.
`wasmkeep_gated_answers`, `wasmkeep_gated_answer_bytes`,
`wasmkeep_gated_answer_wait_seconds` and `wasmkeep_gated_answers_unknown_total` show it
([metrics](reference/metrics.md#batched-writes)).

A deploy of such a class is refused, saying what to do, until the
[upgrade floor](cluster-upgrades.md#versions-the-upgrade-floor-and-finalize) is 0.31 and every live node
announces the word `gated`, and the app writes ownership records with the recorded head, as a new app does from
its first deploy, that of this class included (for any other, see [below](#enabling-the-recorded-head-format)).
Just after that format is enabled a live node may not go by those records yet. An actor taken in that moment runs
`strict` until it is let go, and the node's log says so: `exec-durable` waits for its own upload there, and the
answer to a plain `exec` does not wait for the bucket. A component of WASI 0.3 is refused in such a class.
Without a bucket the mode changes nothing.

## Opt in to writes held by a peer

A class with `writes = "peer-held"` (or `deploy --writes CLASS=peer-held`)
acknowledges a write once a second node of the cluster, the actor's
**witness**, holds it fsynced, instead of once the bucket does. The owner
still uploads every write to the bucket, in order, right behind; the
witness drops what has landed. It shortens what a durable write waits for
when the bucket is slower than a round trip between two nodes. It is a
strict class in every other way: writes are captured and cut into
segments as a strict class's are.

A deploy of such a class is refused, saying what to do, until:

- every live node of the app announces the `witness` word: it has a
  cluster listener (TLS), and does not withhold the word
  (`serve --no-witness`);
- the app writes ownership records with the recorded head, as a new app
  does from its first deploy, that of this class included (for any other, see
  [below](#enabling-the-recorded-head-format)).

Each tenure names its witness right after it acquired and restored the actor: the node with
the highest rendezvous weight for the actor among the live nodes that
announce the word, the owner left out. A tenure with no such node is
strict throughout, and so is one acquired while the node could not
confirm that every live node announces the word (on a slow bucket, the
first acquisitions after a node starts can be). A
tenure that lost the level, or had none, gets it back without being released: on the
same witness when it answers again, or on another one that its owner
writes into the record
([cluster operations](cluster-operations.md#a-tenure-that-gets-its-level-back)).

What each call means in a `peer-held` class:

- `exec-durable`, and the upload of plain writes at an event's end: wait
  for the witness, while it answers within a second and the actor's writes
  not yet in the bucket stay within 4 MiB and 2 s. Past either bound, or
  once the witness stops answering, they wait for the bucket as a strict
  class's do, until the witness answers again or another is named.
- Such a wait has no deadline of its own: under a sustained backlog (a
  bucket slower than the actor's writes), a write can wait until the
  event's wall-clock limit (30 s by default). The event then fails with
  nothing acknowledged, the write may or may not be kept, the actor is
  reopened at its next event, and that tenure is strict until the actor
  is next released cleanly. The remedy is a faster bucket or fewer
  writes. `wasmkeep_witness_backlog_waits_total`,
  `wasmkeep_witness_backlog_age_seconds` and
  `wasmkeep_event_cuts_total{reason="wall"}` show it.
- `storage.flush`: unchanged. It returns once the bucket holds every write
  committed before the call. Use it when one write must be in the bucket
  before you answer.
- `delete-self-durable`, a snapshot and a reset wait until the bucket
  holds every earlier write first.
- A drain, a move and hibernation flush first and hand over nothing owed to
  the witness. So does a clean stop, but only while the bucket keeps up: it
  waits for some seconds, not for as long as it takes. A stop that logs
  `not complete` can leave acknowledged writes on the witness alone.

What it promises: **one node lost loses no acknowledged write.** The owner
lost: the node that takes the actor over first seals what the witness
holds, uploads it, and only then serves. The witness lost: the owner
still uploads everything, and its later writes wait for the bucket.

What it does not promise:

- **The owner and its witness lost together**, before the upload lands,
  lose the writes acknowledged in that window (at most 4 MiB and 2 s of
  each actor's). The actor then waits (503) rather than serve without
  them, until the witness's node returns with its data directory or an
  operator gives them up with `wasmkeep actor accept-loss`
  ([cluster operations](cluster-operations.md#an-actor-that-waits-for-its-witness)).
  The choice of a witness does not know which nodes share a machine. With two
  nodes of an app on one machine, some actors have both copies there, and
  losing that machine's disks is this case. **Run one node of an app on each machine.**
- **Two failures in sequence** can stop an actor that owes nothing. A
  record keeps naming its witness after the backlog emptied. If that
  witness's data directory is lost for good (a replaced disk, a wiped
  node) and later the owner stops uncleanly, the takeover waits for a
  store that never comes back, though the bucket holds everything.
  `wasmkeep actor accept-loss --node <id>` ends that wait, losing nothing
  in that case. This window is narrow, not closed: an owner
  whose witness comes back as another store, drains, or stays away writes
  its record again to name a store that is there, or none, so only an
  owner lost before that write landed leaves the wait. That write comes
  no sooner than 10 s into a tenure and at most once in 5 minutes for
  one tenure, and for a witness that is only silent or away, after
  2 minutes; a tenure that has named every store it may (`spent`) keeps
  the record it has. Drain a node before you wipe its data
  directory, and keep the directory of a node you replace until its
  actors have been taken over. A drained node can still be named as the
  witness of tenures held elsewhere: once drained it logs how many
  ownership records name it, every minute, and its directory can go when
  that count is zero
  ([cluster operations](cluster-operations.md#an-actor-that-waits-for-its-witness)).
- **A stop of all nodes while the bucket is slow** can leave the last
  acknowledged writes of an actor on its witness's disk alone. If a node's stop
  said `not complete`, keep the data directory of every node until they run
  again. The witness then brings those writes into the bucket by
  itself, within about a minute for a few actors and some minutes for a
  thousand, whether or not anybody calls them (an actor whose name has more than
  small letters, digits, `-`, `_` and `.`: after five minutes). `wasmkeep cluster verify` names the actors that still wait.
- A backup or an export taken while writes are held only by the witness
  does not have them yet.
- After a takeover from an unclean stop, the actor's tenure is strict
  until it has resolved what the earlier witness held and named a witness
  of its own, some seconds later; a witness that is drained or upgraded
  turns the tenures that named it strict until it answers again or
  another is named: a draining witness refuses their next write, a
  stopped one does not answer it.

A batched class does not use the witness: its `exec-durable` and `flush`
keep the bucket's acknowledgement.

Use plain writes for state whose loss the application can repair, and
durable operations for promises it must keep. For throughput changes
available now, see [Designing for hot actors](designing-for-hot-actors.md).

### Enabling the recorded-head format

Check the setting and switch if the app still writes version 1 records.
The app goes on serving. Pause backups and wait for any running backup to finish.

```bash
wasmkeep app format --app acme/shop --bucket s3://my-bucket/prefix
wasmkeep app format --enable --app acme/shop --bucket s3://my-bucket/prefix
```

On exit code 3 the switch is made. Repeat `--enable` until it exits with 0 before resuming backups.
Each node lets go of
the actors that it has: their open sockets close once, as before a move, and the next request takes the actor again
([the recorded-head ownership format](cluster-upgrades.md#the-recorded-head-ownership-format)). Then deploy the class.
