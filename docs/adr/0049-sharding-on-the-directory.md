# 0049. Sharding with controlled resharding on the shared directory

- Status: accepted (2026-12-05); built as a **preview** in `0.12`. **How it works now is
  in [Sharded maps](../protocols/sharded-maps.md)**: the rules, the steps of a change,
  the messages, and each failure case with its test. This record keeps why it was
  decided. What a restore does to a map was decided again in
  [ADR 0058](0058-a-restore-brings-back-rows-not-rights.md).
- Milestone: `0.12.0`
- Follows: [ADR 0040](0040-directory-broadcast-groups-and-the-reconnecting-room.md)
  (the directory),
  [ADR 0047](0047-aggregation-trees-on-the-directory.md) (its three routes),
  [ADR 0015](0015-kv-and-queues-as-sdk-patterns.md) (`kv`, the first user),
  [ADR 0034](0034-batched-plain-writes.md) (`storage.flush`),
  [ADR 0046](0046-a-write-acknowledged-once-another-node-holds-it.md) (`peer-held`),
  [ADR 0025](0025-calling-several-actors-at-once.md) (two chains that wait on each other)
  and [ADR 0033](0033-data-access-export-and-online-backup.md) (restores)

## Context

`kv` spreads keys over a fixed number of shard actors. Changing that number moves keys, so
it needs a migration. This record is that migration, made a protocol: ranges in a directory,
shards that own ranges, and a change that moves one range while the others serve.

A tree of aggregations may treat the directory as a hint, since any leaf is a right leaf. A
shard may not. A request to the wrong shard must be refused. And "wrong" cannot be decided
from a copy of the map: a shard that restarts knows nothing but what its database holds.

What the platform gives:

- Only the actor that created a map may change it, in one durable transaction, conditional on
  the map's version.
- A front has no memory between requests. A lookup for each request puts all of them through
  one actor.
- An event has a limit of 30 s. A call that timed out may still run later at the other side.
- `storage.flush` returns once the bucket has every write committed before it, in every mode.
- A restore puts each actor back at its own moment.

## Decision

One SDK module, with a sharded key-value store as its first user. The app deploys the shard's
code as an internal class, beside a directory class. A change is started by an operator or by
the app; since 0.17 also by a policy, if the app sets one.

Two durable facts keep two shards apart, in this order:

1. **The source is fenced.** It refuses the range, and the bucket has that fact, before the last
   page leaves.
2. **The target is activated.** It serves only on the source's `open`, which comes after the
   target sealed its copy and after the directory took the change.

A crash between the two leaves the range served by nobody, and the source's alarm goes on from
the recorded step. **The directory is not what keeps two shards apart.** It is where callers are
sent, and the point after which a change only goes forward.

The sections had numbers, and code and tests name them by these:

| Section | Subject | Now in |
| --- | --- | --- |
| 1 | The map, the shards, the keeper | [The actors](../protocols/sharded-maps.md#the-actors) |
| 2, 4 | A shard serves only what its database says; the invariant | [Who may serve](../protocols/sharded-maps.md#who-may-serve) |
| 3 | Calls go one way | [Calls that can wait for each other](../protocols/sharded-maps.md#calls-that-can-wait-for-each-other) |
| 5, 6 | A change, step by step; the closed window | [A change](../protocols/sharded-maps.md#a-change-step-by-step) |
| 7, 8 | Routes; the key-value store | [Reading and writing through a map](../protocols/sharded-maps.md#reading-and-writing-through-a-map) |
| 9 | Hold, `check` and `repair` | [Holding, checking, repairing](../protocols/sharded-maps.md#holding-checking-repairing) |
| <a id="10-the-api"></a>10 | The API | [Key-value and queues](../kv-and-queues.md#a-store-on-a-map-preview), [API reference](../reference/api.md) |
| 11 | The workload and its cells | Below |
| 12 | No change of a format, an interface or a gate | True until 0.18, when the host began to say which incarnation calls |

## Does correctness need a host read path?

**No.** A caller with an old map reaches a shard that gave the range away, and gets a refusal from
that shard's own rows. A caller with the new map, before the target opened, reaches a range that is
on its way, and gets `503`. A front with a wrong count guesses a shard, and is served only if that
shard has the point. In each case the answer comes from the one shard whose durable rows say so, or
it is a refusal.

What a read path outside of events would buy is speed, for the `Directory` route and for fronts on a
map that left the shape of `setup`. That is a question for a later release.

## The workload, written before any run

Three servers with one node each, next to their bucket. A strict class, values of 256 bytes, one
million keys, half durable `put` and half `get`. A **knee** is the highest step of 120 s at which 97 %
of the requests are answered with a p99 of at most `max(500 ms, 2 × B)`. `B` is the bucket's own p99
for a durable write of 256 bytes in the same session. (It was 500 ms alone until 2026-12-17: a strict
shard cannot be faster than its bucket, which answered in 0.42 s.)

| Cell | What runs | Target |
|---|---|---|
| M0 | 1 shard, steps to the knee | None: the baseline |
| M1 | 16 shards, `Shape(16)`, steps to the knee, then 900 s at half of it | At least 8 times M0's knee |
| M2 | 16 shards, `Directory` | None: this route's ceiling |
| M3 | M1 at half its knee; a shard of about 100 MiB is split, then merged back | No key lost, none doubled, never two shards for one key. Reported: the closed window, refusals, the callers' p99 |
| M4 | M3, with a node killed inside each step | The same, and the change ends without an operator |
| M5, M6 | M4 in a batched class; M3 in a `peer-held` one | As their modes promise |
| M7 | A map of one shard with the default policy, grown to 512 MiB and emptied to 64 MiB, nodes killed meanwhile | It splits and merges by itself; no key lost; never two changes at once. Not run yet: the policy stays off by default until it passed on two releases. |

## Later decisions

The date is the name that code and tests use. The full texts are in Git, in this file at the tag
`v0.19.0`.

| Date | Decision, and why | Now in |
| --- | --- | --- |
| <a id="amendment-of-2026-12-14-the-v1-wire-is-settled"></a>2026-12-14 | The `v1` wire is frozen, and readers ignore what follows the fields they know. Before, both ends had to be of one SDK version. | [The bytes](../protocols/sharded-maps.md#the-bytes) |
| 2026-12-15 | The hold and `check` | [Holding, checking, repairing](../protocols/sharded-maps.md#holding-checking-repairing) |
| 2026-12-16 | `repair`. The directory decides who serves, rows travel only by the protocol, and nothing is deleted outside it. | The same |
| 2026-12-17 | The copy waits between pages: without it, every request for the range that the source keeps waited for a page. Also a cheap `summary`, and the version in each answer. | [A change](../protocols/sharded-maps.md#a-change-step-by-step) |
| 2026-12-18 | A policy that reshards by size | [A map that splits by itself](../protocols/sharded-maps.md#a-map-that-splits-by-itself) |
| 2026-12-18, #686 | A source and its target compare rounds and the id of the last page: a source put back could go on from a copy that was not its own | [What each part guarantees](../protocols/sharded-maps.md#a-change-step-by-step) |
| 2026-12-19, twice (#830, #835) | A cancel, and a copy ahead of its source, are set aside and not emptied: rows acknowledged after the restore point were deleted | [A shard that was put back](../protocols/sharded-maps.md#a-shard-that-was-put-back) |
| <a id="amendment-of-2026-12-22-the-host-says-which-incarnation-calls"></a>2026-12-22 | The host says which incarnation calls, and counts restores. A peer cannot tell by itself that a caller was put back. | [The host](../protocols/sharded-maps.md#the-host-an-actor-knows-that-it-was-restored) |
| 2026-12-22, "who may serve" | Only the map, asked in the event, lets a shard serve | [Who may serve](../protocols/sharded-maps.md#who-may-serve) |

## Alternatives

- **A check against a cached map, with a version in each request.** A restarted shard has no copy, and a
  copy is what goes stale.
- **The directory as the fence:** the target serves as soon as the map names it. A source that has not
  heard yet still serves, and two shards answer.
- **The keeper copies the rows.** Every row crosses two calls, and the fence is recorded away from the shard
  that must refuse.
- **No keeper:** the map's ownership passes from source to source. Shards then call each other in both
  directions.
- **The target confirms pages later.** Faster, and right for a flow that never ends. A copy ends, and a
  durable page lets the target be the only record of progress.
- **Reads from the source while the range is closed.** A restarted source cannot know whether the target has
  opened.
- **Waiting out the clocks between fence and activation,** so that a restore to one moment never brings back
  both. It does not cover a backup, whose actors are copied at different moments.
- **A policy by load, CPU or latency.** A shard does not count its requests. Size first.

## Consequences

- A hot key space becomes many actors, each strongly consistent for its keys, and their number can change
  while they serve.
- A change refuses one range for a time that is short when everything answers, and has no bound when it does
  not.
- Every write to a range being copied also writes a row to the list of changed keys. Every request reads a
  small table.
- The app deploys the keeper with the shard class, and one more directory actor for each map.
- A front is fast only on a map that `setup` built.
- A restore needs `check`, and sometimes `repair`.

## Not settled

- A deadline for each call: one that does not answer holds a source past its budget.
- Slowing the writers of a range whose copy never ends.
- Several changes at once, on ranges that share no shard.
- A shard that remembers where its ranges went after the change has ended.
- Moving a store with a fixed number of shards onto a map, and ending a shard that owns nothing.
- A target for the closed window, once M3 and M4 have reported it.
