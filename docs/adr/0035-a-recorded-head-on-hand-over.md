# 0035. A recorded head on hand-over

- Status: accepted and built in `0.5.0`; off until an app enables it. **How it works
  now is in [Hand-over: the recorded head](../protocols/hand-over.md)**: the rules,
  the order of steps, the bytes, and each failure case with its test. This record
  keeps why it was decided.
- Date: 2026-11-15; accepted 2026-11-17
- Amends: [ADR 0007](0007-replication-protocol.md) (a restore must prove the head),
  [ADR 0020](0020-one-lease-per-node.md) (version 2 of the record, and the order in
  which a hold ends), [ADR 0024](0024-socket-home.md) (a parked hold's head),
  [ADR 0012](0012-bucket-garbage-collection.md) (nothing is collected before the
  proof), [ADR 0028](0028-actors-that-end.md) (idle removal proves the head first,
  and a refusal keeps the idle date)
- Follows: [ADR 0033](0033-data-access-export-and-online-backup.md) (restoring past
  state as a new write) and [ADR 0034](0034-batched-plain-writes.md)
  (acknowledgements and barriers)

## Context

A successful PUT does not mean that every S3-compatible bucket includes its key in
LIST at once. On a hand-over, a listing can describe a complete but old chain. It
has no missing link, and its checksums pass. The next owner can activate from it and
write in a newer generation. Acknowledged writes are then left on an abandoned
branch.

The ownership record carried only a holder and a generation. Three things made the
repair more than one more field:

- **A process may take an actor back before its own release landed.** A pending
  release, or a parked hold, knows more than the bucket.
- **Collection removes old objects on purpose.** A rule that asks for the original
  object for ever would break failover on a correct bucket.
- **An acknowledgement and the end of a hold could cross.** The replica checked the
  lease, and its caller moved the head later. A hold ended in between would record
  too little.

## Decision

A releasing owner records its acknowledged position and checksum in the same
conditional write that frees the actor. The next owner proves that its restored state
covers this position, before it activates.

The record also names the generation in which the requirement was established
(`set-at`). A later generation wrote only after it had proven the requirement. So its
objects prove the descent, even when the original object has been collected.

The requirement is a minimum. Later uploads that extend the proven chain are kept, as
ADR 0007 allows.

Strongly consistent GET, conditional writes and LIST stay requirements of the bucket.
This decision protects complete hand-overs from some listings that are behind. It does
not make such a bucket supported.

Six parts were decided. Code and tests name them by these numbers:

| Part | Decision | Now in |
| --- | --- | --- |
| 1. The recorded requirement | `wasmkeep-owner 2`: head, `set-at`, completeness, idle date | [The bytes](../protocols/hand-over.md#the-bytes) |
| 2. Local ordering | One lock for acknowledging and ending; a table of the heads that ended holds froze | [The order of steps](../protocols/hand-over.md#the-order-of-steps) |
| 3. Proof and discovery | Ways to prove a head; ten listings in 15 s; pauses after a refusal | [Proving the head](../protocols/hand-over.md#proving-the-head), [when it is not visible](../protocols/hand-over.md#when-the-head-is-not-visible) |
| 4. Crashes | After a crash the head is a minimum, and the bucket's listing decides | [Known limits](../protocols/hand-over.md#known-limits) |
| 5. Enablement | A setting for each app, one way, only with every node able and stopped | [Switching it on](../protocols/hand-over.md#switching-it-on) |
| 6. Restore, erase, replacement | A restored or erased state is a new step; a whole-app restore writes no records | [Restores and deletes](../protocols/hand-over.md#restores-and-deletes) |

### Where the build differs from the plan

- No held record says `complete-inherited`. The plan had such a phase, with one more
  write before the first upload. Nothing reads completeness, since every requirement
  is a minimum. So the write bought nothing.
- The setting and the peers' words are read once for each period of a valid lease, not
  on a timer.
- One listing has no deadline of its own. The number of listings and the 15 s bound the
  whole.
- A local copy at the exact head does not prove it while the listing is behind. That
  would only save a wait.

## Later decisions

The date is the name that code and tests use. The full texts are in Git, in this file
at the tag `v0.19.0`.

| Date | Decision, and why | Now in |
| --- | --- | --- |
| 0.5.1, S3 | An idle removal that is refused keeps the actor's idle date, so the actor still ages | [When the head is not visible](../protocols/hand-over.md#when-the-head-is-not-visible) |
| 0.5.1, S4 | A local file that contradicts the record is set aside, and the bucket is judged | [Proving the head](../protocols/hand-over.md#proving-the-head) |
| 0.5.1, S6 | A missing link is listed again within the bound, then reported as an incomplete history | [When the head is not visible](../protocols/hand-over.md#when-the-head-is-not-visible) |
| 2026-12-18 | A record below the evidence's generation is another life of the actor: nothing is carried into it | [The table in memory](../protocols/hand-over.md#the-table-in-memory) |
| 2026-12-23 | Evidence goes when a write lands, not when a read says so: one old answer dropped it, or gave a hold on a record whose release was under way (#800) | [The table in memory](../protocols/hand-over.md#the-table-in-memory), [taking an actor](../protocols/leases.md#taking-an-actor) |
| 2026-12-24 | A head that its own holder collected is proven by the snapshot it left. Since a tenure may write its record again and go on (ADR 0046), every node refused such an actor for good after its node was lost. | [Proving the head](../protocols/hand-over.md#proving-the-head), way 4 |

## Alternatives

- **Only diagnose the bucket, or wait twice.** Useful checks, but neither prevents an
  activation from an old chain that looks complete.
- **Ask for the original object for ever.** Collection and erasure remove it rightly.
  Failover would break on a correct bucket.
- **Record only a lower bound after a lapse.** Gives up the protection for releases
  after a lapse that recovers. The shared lock keeps it without blocking the lease.
- **Publish before every durable reply.** Would protect a crash too, but adds a write to
  every acknowledgement. That is another protocol.
- **Append the fields to version 1.** Older readers would ignore and erase them without
  a word. A new header makes them refuse.
- **A number for each acquisition in the record** (`wasmkeep-owner 4`). It would tell two
  attempts apart even with two old answers in a row. Older nodes could not read it. Not
  worth it for buckets that are not supported.
- **Keep the object at the recorded head from collection.** Proves nothing to an older
  node, and frees no actor that is stuck.
- **Move the record's head up before each collection.** One more conditional write for
  each collection of each actor that writes. The proof would have to stay anyway, for the
  histories that exist.

## Consequences

- A complete hand-over has a floor that can be checked. A listing that is behind for a
  moment costs a wait. Evidence that stays missing refuses the actor.
- Collection and erasure keep their bounds.
- There is no extra write: the head travels in writes that are made anyway.
- The switch is a step of its own for the operator, and has no way back.
- Recovery after a crash still rests on the bucket's listing.
- No measurement was made for this decision. The 15 s and the ten listings are bounds on
  load, not a statement about any bucket.
