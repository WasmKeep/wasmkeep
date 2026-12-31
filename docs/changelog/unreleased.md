# Unreleased

[All versions](../../CHANGELOG.md)

---

A third way for a class to write, as a preview: `gated`. Many callers can write to one actor, none of them is told
"saved" before the bucket has the write, and the actor does not stand still for each upload.

**A class that does not ask for it keeps its mode.** For such classes this release only repairs three faults of `batched`
([below](#fixed)). A deploy with `writes = "gated"` is refused until the app's upgrade floor is 0.31, every live node
knows the mode, and the app writes ownership records with the recorded head.

### Breaking changes

### Added

- **`writes = "gated"` for a class, as a preview.** The actor commits on its node and runs its next events, whose
  writes share uploads, as in a `batched` class. Everything that leaves the actor waits until the bucket has the writes
  it can speak of: the answer to a request or a call, a call to another actor, an outbound request, a socket message, a
  file, a connector call. So no caller is told of a write that a node's death can still take back. Set it in
  `wasmkeep.toml`, or with `deploy --writes CLASS=gated` ([opt in to gated writes](../what-saved-means.md#opt-in-to-gated-writes)).
  It needs the app's upgrade floor at 0.31, every live node announcing `gated`, ownership records with the recorded
  head, and a component of WASI 0.2. Before you switch a class, read the next three points.
- **In a gated class, `exec-durable` returns before the bucket has the write.** `ok` means: committed here, and told to
  nobody before it is durable. The answer waits in its place. Code that hands a row to somebody by a way that the node
  does not see must call `storage.flush` first.
- **Commit before you call out.** In a gated class, a call, an outbound request, a socket message, a file or a
  connector call inside an open transaction ends the event with an error that says so, and nothing is sent. Look for
  calls between `BEGIN` and `COMMIT` before you switch a class.
- **Commit before you stream a large answer.** An answer's body has 1 MiB of room while it waits; past that the
  actor's write waits. A body that reaches 1 MiB inside an open transaction is refused at once: the caller gets `500`,
  or a body that breaks off, and the node's log says "Commit before you stream."
- **An outcome that nobody knows is said so.** When an upload fails or the node loses the actor while an answer waits,
  the caller gets `503` with `x-wasmkeep-outcome: unknown` in place of the answer, never "not run". The write may or may
  not be kept: a caller that sends it again must make it safe to run twice.
- A component's start functions run behind the gate too: what they send waits for the bucket, as in an event.
- Four metrics show what waits ([metrics](../reference/metrics.md#batched-writes)): `wasmkeep_gated_answers` and
  `wasmkeep_gated_answer_bytes` (held now), `wasmkeep_gated_answer_wait_seconds` (how long an answer waited) and
  `wasmkeep_gated_answers_unknown_total`, by `reason`.

### Changed

- **The pages for an operator say that they show what the bucket has.** `wasmkeep inspect` and its SQL page,
  `actor sql`, `actor export` and the change feed read the bucket, as before. A write that a node has committed and not
  uploaded yet is not in them for that moment. The inspector's page and the guides now say so.

### Fixed

- **In a `batched` class, `exec-durable` or `flush` called while a component starts could fail and stop the actor.**
  A component can run code of its own when an instance of it is made (a start function). When that happened under a
  hold that already had writes on their way (the instance before it had trapped, say), the call failed with "committed locally but not
  durable", and the node gave the actor up and restored it from the bucket: plain writes of the last moments that were
  not uploaded yet were dropped with it, as when a node dies. No write that was reported durable was lost, and no call
  was answered `ok` wrongly. Such a call is now the hold's flush, as in an event.
- **In a `batched` class, an event that was queued when an upload failed ran on the actor the node was about to give up.**
  Its statements were refused and its caller got an error. An event that nobody sends again was lost: an actor
  might never hear that a WebSocket had closed. Such an event now runs on the actor as restored from the bucket.
  No write that was told as durable was affected.
- **In a `batched` class, a clean stop that began while an actor waited for an upload at the end of an event did not end
  that wait.** With a bucket that did not answer, the actor could stand past the stop's deadline, and the node then let
  it go without counting what was lost in `wasmkeep_plain_events_dropped_total`. The wait now ends at the deadline, as
  one that begins after the stop does.
- **`wasmkeep actor copies` said that a deleted actor had been used again** when a node had only taken it once more to
  clear what was left of it. It now says that the newest of its history is the delete.
