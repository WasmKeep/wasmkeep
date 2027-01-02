# What saved means

When may you tell a caller "saved"? This page helps you choose the right write
call, and the right write mode for a class.

**The short answer:** use `exec-durable` for the last write before you answer,
and leave the class in its default mode, `strict`.

## Choose a call

| You want to | Call | Success means |
| --- | --- | --- |
| Keep something you can lose, such as a cursor position | `exec` | Written on this node. A crash can lose it |
| Tell a caller that an order is saved | `exec-durable` | It is safe |
| Save several changes together | `exec("BEGIN")`, your statements, `exec-durable("COMMIT")` | All of them are safe, or none happened |
| Make earlier plain writes safe | `flush` | Every write before the call is safe |

<img class="moving" src="../images/what-saved-means.svg" alt="The same write, made in two ways, and the server dies during the upload. With exec, the caller is told “saved” at once, and the write is gone. With exec-durable, the caller gets no answer, tries again, and is told “saved” once the bucket has the write." width="960">

**Safe** means:

- **on one server without a cluster:** on disk (after an fsync). If you lose the
  disk, you lose the data. Keep [backups](../operate/backup-and-restore.md).
- **in a cluster, even with one node:** in the bucket. Always restart the node
  on the same bucket and prefix.

`serve --bucket` without `--node-id` is not a cluster: only the code comes from
the bucket, and the data stays on the server's disk.

Two [write modes](#choose-a-write-mode) change this for a class: `peer-held` and
`gated`.

An event is not a transaction. Outside `BEGIN` and `COMMIT`, each statement is
saved alone. If your code crashes, an open transaction is undone, but earlier
statements stay.

## Choose a write mode

Each class has one mode. Start with `strict`. Change it when you have measured
that writes to one actor are too slow.

| Mode | A durable write is answered when | What can be lost after an answer | Pick it when |
| --- | --- | --- | --- |
| `strict` (default) | the bucket has it. The actor waits | Plain writes of the event that was uploading | You have not measured, or each actor writes little |
| [`batched`](#batched-writes) | the bucket has it. The actor waits | Plain writes of several events | Most writes are plain, and your app can repair a loss |
| [`peer-held`](#peer-held-writes) | a second node has it on disk. The actor waits | Plain writes. Durable writes too, if both nodes are lost before the upload | The bucket is slow and the nodes are close together |
| [`gated`](#gated-writes) (preview) | the bucket has it. The actor goes on with other events | Nothing | Many callers write to one actor, and it seldom calls out |

Set it in `wasmkeep.toml`, or with `deploy --writes CLASS=MODE`. For a class
given with `serve --actor`, use `serve --writes CLASS=MODE`:

```toml
[classes.orders]
component = "orders.wasm"
writes = "batched"
```

Outside a cluster, `batched` and `gated` change nothing. `peer-held` needs a
cluster.

In `strict` mode, a plain `exec` returns at once and your answer can leave
before the upload. But the actor's next event waits for that upload. So plain
writes alone do not make a busy `strict` actor faster.

## Save before answering

This example gives each new entry of a ledger a number. A caller sends a list of
IDs, each one once. An ID that is sent again keeps its number.

```sql
CREATE TABLE ops (seq INTEGER NOT NULL UNIQUE, id TEXT NOT NULL UNIQUE);

INSERT INTO ops (seq, id)
SELECT COALESCE(MAX(seq), 0) + 1, ? FROM ops WHERE true
ON CONFLICT (id) DO UPDATE SET seq = seq;
```

The second statement is `INSERT` in the code. In Rust:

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

In TypeScript:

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

The durable call is `storage.exec_durable` in Python, `wasmkeep.ExecDurable` in
Go, `wk_exec_durable` in C and `wk.execDurable` in Zig.

Rules:

- Check the whole list before you write.
- Keep the transaction in one event. Inside it, only `COMMIT` or `END` can use
  the durable call.
- Answer only after the durable call succeeds. This includes HTTP headers and
  socket messages that suggest success.
- If a statement fails, roll back and refuse the whole list.

The full programs: [Rust](../../bench/ledger/src/lib.rs),
[TypeScript](../../sdks/typescript/test/ledger-batch.test.ts).

## Flush earlier commits

`flush` returns when every write that this actor committed before the call is
safe. It is `storage::flush()` in Rust, `storage.flush()` in TypeScript and
Python, `wasmkeep.Flush()` in Go, `wk_flush()` in C, `wk.flush()` in Zig, and
`flush()` in D, MoonBit, Blood and Goose.

- Inside an open transaction it is refused with `not-allowed`. Use a durable
  `COMMIT`.
- It cannot join separate commits into one transaction.
- It covers this actor only, not other actors or services.

## When a write or an answer fails

| What happened | What you know |
| --- | --- |
| It failed before the commit | Nothing was written. Earlier commits stay |
| The node died after a plain write | The write can be lost, even if the client got an answer |
| A durable call failed, or the connection broke | **You do not know.** The write may be safe |
| The durable call succeeded, but the answer was lost | The write is safe (in `gated` mode, maybe not yet). The client does not know it |

Never catch a storage `internal` error and answer "saved". Do not retry the
write in the same event. An `internal` error that starts with
`not durable: still uploading` means that the wait ended but the upload goes on.
The write can still become safe. After any other `internal`, fail the request.

The caller can tell two cases apart when WasmKeep itself answers:

- **`x-wasmkeep-outcome: unknown`**, with no `Retry-After`: the request may have
  run. Check the result before you send it again.
- **`503` with `Retry-After: 1`** and no such header: it did not run. Send it
  again.

A `503` that your own code sends promises neither. The same is true for the
SDK's `unavailable` helper in a front.

A connection that closes with no answer tells you nothing. The node may have
died, or the network broke. A healthy node closes a connection only when:

| Reason | Did the request run? |
| --- | --- |
| The node is stopping and had not read the request | No |
| The node is stopping and the request took more than 10 s | Maybe |
| The client took more than 30 s to send the request's headers | No |
| The client read nothing of the answer for 60 s | Yes, or part of it |

[When a server dies](../operate/failover-and-scaling.md) says what callers see
and for how long.

## Make retries safe

WasmKeep does not remove duplicates for you. If a client can retry, give each
operation an ID:

1. The client makes the ID before the first attempt, and sends the same ID each
   time, to the same actor. Include the user and the kind of operation, so that
   two requests never share an ID.
2. In a transaction, look for the ID. If it is there, check that the input is
   the same, and answer with the stored result. Refuse the same ID with other
   input.
3. If it is not there, make the changes and store the ID, a fingerprint of the
   input and the result. Commit with `exec-durable`, then answer. Wait for a
   durable write on a retry too.
4. Keep the ID for as long as a client may retry. If you delete it, an old
   request can run again.

For an edit, check the version that the client expects too. An old retry must
not overwrite a newer edit.

**Calls to other services are not part of the transaction.** Calls to other
actors are not either. Save the pending work first, send it with an ID that the
receiver checks, then save that it is done. If the receiver cannot check for
duplicates, a lost answer needs a manual check.

## Make alarms safe to repeat

An alarm fires **at least once**. It can run again after a crash. Save its work
and a "done" mark in one durable transaction. When the mark is there, return and
do nothing.

If you promise that a job will run, set its alarm before the durable commit that
accepts the job. Setting an alarm is not durable on its own. See
[Alarms](concepts.md#alarms).

[Queues](kv-and-queues.md) deliver at least once too. Remove duplicates by queue
and message ID. A producer that retries can create a second message, so put your
own ID in the message as well.

## Batched writes

The actor goes on with later events while an upload is under way, and their
writes go up together.

- **Plain writes are the ones you can lose.** If the node dies, you lose the
  upload under way and the writes after it: about the last two upload round
  trips. When the bucket stalls, it is up to `--max-unsent-age` (500 ms by
  default) plus two events. An event that runs for a long time keeps its own
  writes on the node until it ends or flushes.
- **After a failover, state can go back in time.** Users may have seen a value
  that is gone. A number that your code gave out can be given out again.
- **`exec-durable` and `flush` keep their promise.** They can take up to one
  more round trip.
- **Moves, drains, sleep and clean stops lose nothing** while the bucket works.

In a two-hour test with 39 kills, 785 of 1,237,008 plain writes were lost, and
no durable write
([results](../../bench/results/2026-11-16-57b76c2-soak-ovh-bhs-3vps-2h-batched-57b76c2-batched.csv)).
This is one test, not a limit.

## Gated writes

**This mode is a preview.** `exec-durable` returns at once, as `exec` does. The
node then holds back everything that leaves the actor until the bucket has the
writes behind it: answers, calls, outbound requests, socket messages, files and
connector calls. So nobody hears of a write that can still be lost. The actor
runs other events meanwhile, and they share uploads.

<img class="moving" src="../images/gated-writes.svg" alt="Four callers write to one actor at the same time. With strict, each write waits for the upload before it: four uploads. With gated, the four writes share one upload, and the callers get their answers together. In both, no answer leaves before the bucket has the write." width="960">

In one local test, eight callers waited on one actor with uploads of 100 ms.
`strict` did 11 durable writes a second, and `gated` 40. A single caller gains
nothing.

### Before you deploy a gated class

The deploy is refused, and says what to do, until:

- the [upgrade
  floor](../operate/upgrading.md#versions-the-upgrade-floor-and-finalize) is
  0.31 and every live node announces `gated`;
- the app [records heads](#enabling-the-recorded-head-format). A new app does;
- the component is not a WASI 0.3 one.

Just after you enable recorded heads, an actor can still run as `strict` until
it moves or sleeps. The node's log says so.

**When you change the mode of a class that runs,** each actor changes between two
events:

- From `strict`: with its next event.
- From `batched`: once its earlier writes are in the bucket. If that takes longer
  than one upload may, the event does not run: a request gets `503` with
  `Retry-After`, a socket whose message came then closes with `1012`, and an
  alarm is tried again later.
- From `peer-held`, to any mode: its writes go to the bucket, its sockets close,
  and the node takes the actor again. Events run in the old mode until then.
  While the bucket is slow, the sockets stay open and the node tries again every
  20 seconds or so. If it turns slow just as they close, they can close again at
  a later try.

### Rules for gated classes

Your code does not need a rebuild, but check these:

1. **`ok` from `exec-durable` does not mean "in the bucket".** To know that
   inside an event, call `flush`. It waits as always.
2. **Commit before you call out.** A call, a request, a socket message, a file
   or a connector call inside an open transaction ends the event with an error,
   and nothing is sent. The same happens if a transaction is open while you
   still write the body of an outbound request. Look for this before you switch:
   it only shows when it runs.
3. **Logs are not held.** A log line, trace or count can name a write that is
   then lost.
4. **A failed upload gives the caller `503` with `x-wasmkeep-outcome: unknown`**
   in place of your answer. An actor that called with `call` gets this `503` as
   a normal response, so look at the status and the header. A typed client
   returns an error. The write may or may not be kept, so [make retries
   safe](#make-retries-safe). If you write again after a part of your answer
   has left, and that write fails, the rest of the answer breaks off.
5. **Calls wait for the bucket** when something was written since the last
   upload. An event that always calls out is no faster than in `strict`.
6. **Use `delete-self-durable` before you tell anyone "deleted".** With
   `delete-self`, calls and messages of the same event can leave before the
   delete is saved. So can an answer that you set before it.
7. **Commit before you answer.** An answer that you set inside a transaction
   still leaves if the transaction is rolled back later, as in every mode.
8. **Commit before you stream a large answer.** An answer's body has 1 MiB of
   room while it waits, less while the node is full. Past that, your write
   waits, and your event's time limit runs. If a transaction is still open, or
   you called `delete-self` before, your write fails and the caller gets `500`
   or a broken body.
9. **Reads wait too.** A read that follows a write is answered after that write
   is in the bucket. Two answers can leave in another order than their events
   ended.
10. **`inspect`, `actor sql`, `actor export`, the change feed and backups** read
    the bucket. They do not show a write that is not uploaded yet.
11. **A caller that takes nothing for 30 seconds loses the rest.** An answer's
    body that is ready breaks off then. One that reads slowly, but reads, does not.
12. **Keep error texts short.** What an event that failed says is cut after
    3,840 bytes.

Behind a slow bucket, answers queue. A node holds at most 64 MiB of them, and for
one actor at most 4 MiB and 1,024 answers. When that is full, the next request
waits before it runs, and large headers wait where you set the answer. Alarms and
socket messages take none of this room. They only wait if a request before them, to
the same actor, does.
[Metrics](../reference/metrics.md#gated-writes) show the queue.

## Peer-held writes

A second node, the actor's **witness**, saves each write on its disk, and then
the write is answered. The upload to the bucket follows. Durable writes are
faster when the bucket is slower than your own network.

**If one node is lost, no durable write is lost.** The next node first brings
back what the witness holds.

### What peer-held writes can lose

- **Both nodes lost together.** If their disks are gone too, you lose the writes
  that are not uploaded yet: for each actor at most 4 MiB, and at most what it
  wrote within 2 seconds. They can be some seconds older than that if an upload
  was stuck. The actor answers `503` until the witness comes back with its data directory, or
  until an operator [gives those writes
  up](../operate/cluster-operations.md#an-actor-that-waits-for-its-witness).
- **Two nodes on one machine count as one.** WasmKeep does not know that they
  share it. **Run one node of an app on each machine.**
- **All nodes stopped while the bucket is slow.** If a stop logs `not complete`,
  keep the data directory of every node until they run again. The witness then
  uploads the writes by itself. `wasmkeep cluster verify` names the actors that
  still wait.
- **A witness's disk that is wiped.** If the actor's own node later stops badly,
  the actor can wait for a disk that never comes back. Drain a node before you
  wipe it. Keep its directory until [no actor names
  it](../operate/cluster-operations.md#an-actor-that-waits-for-its-witness).
- **Backups and exports** do not have a write that only the witness holds.

### What to expect

- A write waits for the bucket instead when the witness does not answer within a
  second, or when more than 4 MiB or 2 seconds of writes wait for the upload. It
  is also so for some seconds after a failover, and while a witness is drained
  or upgraded.
- If the bucket stays slower than your writes, a write can wait until the
  event's time limit (30 seconds by default). The event fails, and the write may
  or may not be kept. Use a faster bucket, or write less.
  `wasmkeep_witness_backlog_waits_total` and
  `wasmkeep_witness_backlog_age_seconds` show it.
- `flush` and `delete-self-durable` still wait for the bucket. Use `flush` when
  one write must be there before you answer.
- Moves, drains and sleep upload first. A clean stop does too, but waits only
  some seconds.

### Before you deploy a peer-held class

The deploy is refused, and says what to do, until:

- every live node announces `witness`. It needs a cluster listener with TLS, and
  must not run with `--no-witness`;
- the app [records heads](#enabling-the-recorded-head-format). A new app does.

[Witnesses](../protocols/witnesses.md) explains how it works.

## Enabling the recorded-head format

`gated` and `peer-held` need it. A new app has it from its first deploy. Check:

```bash
wasmkeep app format --app acme/shop --bucket s3://my-bucket/prefix
```

If the app still writes version 1 records, stop your backups, wait for a running
one to end, then switch. The nodes must be [upgraded and
finalized](../operate/upgrading.md) first. **You cannot switch back.** The app
keeps serving, but open sockets close once.

```bash
wasmkeep app format --enable --app acme/shop --bucket s3://my-bucket/prefix
```

Exit code 3 means that the setting is saved but some nodes are not ready. Run
the same command again until it exits with 0. Then start your backups again and
deploy the class. [More on this
format](../operate/upgrading.md#the-recorded-head-ownership-format).

With this format, a value that an actor read from the bucket and gave to a
caller stays true after a crash. The [upgrade
floor](../operate/upgrading.md#versions-the-upgrade-floor-and-finalize) must be
at least 0.28, and every live node must announce `history-by-record`. A plain
write that is not uploaded can still be lost.
