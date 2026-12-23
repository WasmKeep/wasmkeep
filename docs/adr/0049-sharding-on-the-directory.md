# 0049. Sharding with controlled resharding on the shared directory

- Status: accepted (2026-12-05; proposed 2026-12-02); built as a preview in `0.12` (the Rust
  and TypeScript SDKs and `examples/sharded-kv`, without the restore-time
  `check` and `repair` of section 9); its `v1` wire settled in 0.16
  ([amendment of 2026-12-14](#amendment-of-2026-12-14-the-v1-wire-is-settled));
  the hold, `check` and `repair` of section 9 built in 0.16
  ([amendments of 2026-12-15](#amendment-of-2026-12-15-the-hold-and-check-are-built)
  and [2026-12-16](#amendment-of-2026-12-16-repair-is-built)); the copy's
  pace, a cheap status and section 11's bound in 0.16.1
  ([amendment of 2026-12-17](#amendment-of-2026-12-17-the-copy-yields-a-cheap-status-the-bound));
  a policy by which a map reshards itself by size, accepted and not
  built
  ([amendment of 2026-12-18](#amendment-of-2026-12-18-a-map-that-reshards-itself-by-size));
  the host's half of what lets a shard see that a peer was restored built
  in 0.18
  ([amendment of 2026-12-22](#amendment-of-2026-12-22-the-host-says-which-incarnation-calls)). Statements marked
  *(inferred)* were not read in the code; figures marked *(derived)*
  are computed from measured ones, not measured.
- Milestone: `0.12.0`, "Sharding with controlled resharding on the
  shared directory".
- Follows: [ADR 0040](0040-directory-broadcast-groups-and-the-reconnecting-room.md)
  (the directory, section 2, and its open question 5),
  [ADR 0047](0047-aggregation-trees-on-the-directory.md) (section 6,
  the three routes, and "Sharding cannot route around it"),
  [ADR 0015](0015-kv-and-queues-as-sdk-patterns.md) (`kv`, the first
  user), [ADR 0034](0034-batched-plain-writes.md) (batched plain
  writes, `storage.flush`),
  [ADR 0046](0046-a-write-acknowledged-once-another-node-holds-it.md)
  (`peer-held`), [ADR 0025](0025-calling-several-actors-at-once.md)
  (`reentrant`, two chains that wait on each other) and
  [ADR 0033](0033-data-access-export-and-online-backup.md) (restores).
- Amends: nothing. **No WIT change, no host call, no host change, no
  format row, no gate** ([section 12](#12-no-cluster-format-no-wit-change)).

## Context

`kv` spreads keys over a fixed number of shard actors, and its own
docs say the limit: "the shard count is part of the data layout
(changing it moves keys, so it needs a migration)". This record is that
migration, made a protocol: a map of ranges in the directory, shards
that own ranges, and a **change** (a split or a merge) that moves one
range from one shard to another while the others keep serving.

An aggregation tree could treat the directory as a hint, because any
leaf is the right leaf (ADR 0047, section 6). A shard cannot. A request
sent to the wrong shard must be refused, and "wrong" must not be
decided from a copy of the map: a shard that restarts, or whose node
was replaced, knows nothing but what its database holds.

What the platform gives, and what this record works within:

- Only the actor that created a map may change it
  (`directory.rs`, `State::change`). A change is one durable
  transaction, conditional on the map's version (`expect`), and the
  directory remembers only the latest `op`: repeating it returns the
  recorded result, and a `409` for it means it was not applied.
- A front has no memory between requests (ADR 0040, open question 5).
  A `lookup` per request puts every request through one actor.
- An actor has one alarm, and `kv` already uses it for expiry.
- An event has a wall of 30 s, and a call's deadline is that wall less
  5 s. A call that timed out may still run later at the callee
  *(inferred)*.
- `storage.flush` returns `ok` once every write committed before it is
  in the bucket, in every write mode. In a `peer-held` class
  `exec-durable` returns earlier, at the witness's level (ADR 0046).
  A durable call can answer `not durable: still uploading` and land
  later (ADR 0034, section 4).
- A durable write on three VPS takes 54 to 79 ms at p50 and 0.4 to 1 s
  at p99 ([benchmarks](../benchmarks.md#three-nodes-against-a-real-bucket)).
- A restore puts each actor back at its own moment; no consistency
  across actors is promised (ADR 0033, section 4).

## Decision

One SDK module, in Rust (`wasmkeep_sdk::shard`) and then TypeScript
(`shard` in `@wasmkeep/sdk`), with a sharded key-value store as its
first user. The app deploys the shard's code as one `internal` class,
beside a **directory** class. Nothing reshards by itself: a change is
started by an operator or by the app. (Unless the keeper was given a
policy:
[amendment of 2026-12-18](#amendment-of-2026-12-18-a-map-that-reshards-itself-by-size).)

```text
callers ──get, put──▶ shard ◀──page, open (from the source's alarm)── shard (source)
   │                                                                     │
   └──entries, lookup──▶ directory ◀──split, merge── keeper ◀──begin, commit, end
```

### 1. The map, the shards and the keeper

A **map** has a name (1 to 48 bytes of `a-z`, `0-9`, `_`, `-`). Three
kinds of actor carry it:

| Role | Address | Holds |
|---|---|---|
| shard `n` | `<shard class>/<map>.<n>` | the rows of the ranges it owns, and those ranges |
| keeper | `<shard class>/<map>` | which change is in progress, and the next shard number |
| directory | `<directory class>/shard:<map>` | the published map (ADR 0040) |

The role is read from the actor's own address, as in ADR 0047.

**The keeper owns the directory's map**, because it creates it, and so
it is the only actor that can call `split` or `merge`. It holds no
rows of the app. It is also where "one change at a time per map" is
recorded durably: `expect` alone would stop two commits, not two
copies running at once.

**A shard number is never used twice.** The keeper hands out the next
one with each split. A shard that gave away its whole range stays as an
actor that owns nothing and refuses everything.

**Who serves at the start.** A shard writes its own first state when
it has none *(inferred: `on-init` runs before an actor's first event)*:
shard `0` records the range `[0, 2^64)` as
`serving`; every other shard records no range. `setup` on the keeper
creates the directory's map naming shard `0`. So the first map and the
first shard agree without a call between them, and a shard with no
range row refuses.

The point of a key is the directory's `point` (ADR 0040), with its
shared vectors.

### 2. A shard serves only what its own database says

**State**, in each shard's SQLite (tables prefixed `wasmkeep_shard_`):

```sql
CREATE TABLE ranges (lo BLOB PRIMARY KEY, hi BLOB,       -- 8 bytes big-endian; hi NULL is 2^64
                     state TEXT NOT NULL,                -- serving | closed | incoming | aside
                     version INTEGER NOT NULL);          -- the map version of its last change
CREATE TABLE change (id INTEGER PRIMARY KEY CHECK (id = 1),
                     op TEXT NOT NULL, role TEXT NOT NULL,   -- source | target
                     lo BLOB, hi BLOB, peer TEXT, step TEXT NOT NULL,
                     round INTEGER, have INTEGER, cursor BLOB, last_id BLOB,
                     sealed INTEGER, closed_at INTEGER);
CREATE TABLE delta  (key BLOB PRIMARY KEY);              -- source: keys written since the copy began
-- plus one meta row: born, the map version of the last change, counters for stats
```

Rows of the app carry their point (the key-value table gains a `point`
column and an index on `(point, key)`), so a range is a scan.

**The check.** Every request for a key reads `ranges` in the same
event, from the database, and is served only if the key's point lies
in a range whose state is `serving`. Otherwise:

| Answer | When | The caller |
|---|---|---|
| `409 moved`, with the shard's map version `N` | no range of this shard holds the point, or the range is `aside` | reads the map again and tries the shard it names |
| `503 closed`, with a delay in ms | the range is `closed` or `incoming`: a change is moving it | waits, then tries again |

Reads are refused like writes. Nothing is decided from memory, from
the caller's map, or from a version the caller sends: a caller with any
map, however old, reaches at most a refusal.

**Every fact of the protocol is committed with `exec` and then made
durable with `storage.flush`**, never with `exec-durable` alone, so
that it means "in the bucket" in a strict, a batched and a `peer-held`
class alike. A step that depends on a fact waits for the flush to
answer `ok`. On `not durable: still uploading` the handler sets its
alarm to `now + 50 ms` and does nothing else. A fact committed and not
yet flushed takes effect locally at once when it makes the shard refuse
(the fence). A fact that makes a shard serve is either held back until
its flush (a reopening, section 6) or safe to lose (the activation:
the source is already fenced in the bucket, so losing it restores a
refusal, not a second server).

### 3. Calls go one way

| Who | Calls | In which event |
|---|---|---|
| a front, or an app's actor | a shard (its data, `start`, `cancel`, `status`); the keeper (`setup`, `status`); the directory (`lookup`, `entries`) | its own |
| the **source** shard of the change in progress | the keeper (`begin`, `commit`, `end`); the target shard (`page`, `open`, `drop`, `progress`) | `on-alarm` only |
| the keeper | the directory (`create`, `entries`, `split`, `merge`) | inside `setup`, `begin`, `commit` |
| a target shard, the directory | nobody | |

No handler of a shard makes a call. One handler does, the keeper's,
and only to the directory, which calls nobody. A shard calls another
shard only while it holds the keeper's grant, and there is one grant
per map, so no two shards call each other at the same time. ADR 0025's
two failures cannot be reached: no call enters an actor waiting in its
own chain, and the order source, target, keeper, directory has no
cycle *(inferred: an alarm's event starts a chain of its own)*. A keeper
with a policy also calls shards, from its alarm and only while it holds
no grant: section A6 of the
[amendment of 2026-12-18](#amendment-of-2026-12-18-a-map-that-reshards-itself-by-size)
restates this argument.

**One alarm, several uses.** A shard's `on-alarm` does what is due of
each (the change's next step, the store's expiry), then sets the
earliest next time. Any request to a shard that finds a `change` row
and no alarm pending sets the alarm to now, so a change whose alarm was
lost starts again at the next request.

### 4. The invariant

**For every key, at every moment, at most one shard serves it.** During
a change the moving range is served by none for a time
([section 6](#6-the-closed-window)): short when every node and the
bucket answer, and not bounded by the protocol when they do not. That
is unavailability, never two answers.

Two durable facts carry it, in this order:

1. **The source is fenced.** It commits the range as `closed` and
   waits for `storage.flush` to answer `ok` **before the last delta
   leaves**. From the commit on it refuses the range; from the flush on
   a restarted source refuses it too, whatever the directory says.
2. **The target is activated.** It commits the range as `serving` only
   on the source's `open`, which the source sends only after the target
   answered that it holds the last delta in the bucket (the **seal**)
   and after the directory's `split` or `merge` succeeded at the
   expected version.

A crash between the two leaves the range `closed` on the source and
`incoming` on the target: served by none, and resumed by the source's
alarm from its recorded step.

**The directory is not what keeps two shards apart.** It is the commit
point for callers (where they are sent) and for the driver (after it,
the change only goes forward). A caller sent to the wrong shard by a
stale or a future map is refused by that shard's own rows.

The invariant covers a kill of any node inside any step, a takeover, a
stopped or slow bucket, a call that times out and runs later, and a
caller holding any old map. It rests on the platform's rule that an
actor has one holder at a time (ADR 0020): a node checks that it holds
the actor before each event (`actor/state.rs`) and cuts a running
guest call when its lease runs out (`actor/host.rs`). The module's
tests keep a case for a call already sent that arrives after a
hand-over. "No host change" holds on that guarantee and on the
exclusion that follows. The invariant does not cover a restore to an
earlier point, which rewinds durable facts
([section 9](#9-a-restore-to-an-earlier-point)).

### 5. A change, step by step

A **split** moves the upper part `[at, hi)` of the source's range to a
new shard. A **merge** moves a shard's whole range to the shard that
owns the adjacent range, on either side. These are the two changes the
directory has; moving a boundary is a split and then a merge.

**Who starts it.** An operator's command or the app, through
`Admin::split`, `Admin::merge` or `Admin::setup`, which send `start` to
the source shard. There is no command in `wasmkeep-cli`: the app
exposes the calls it wants behind its own access rule (the example has
`POST admin/split`). Never the system, unless the keeper was given a
policy
([amendment of 2026-12-18](#amendment-of-2026-12-18-a-map-that-reshards-itself-by-size)):
then the keeper sends the same `start`. The keeper grants one change per
map at a time and answers `409 busy`, naming the change in progress,
to any other.

**The state machine** is one row in the source shard (`change`), and
every step is repeatable:

| Step | What the source does, in `on-alarm` | Durable fact, and where |
|---|---|---|
| P1 intent | Records the change it was asked for, with a **request id** of 16 random bytes, and sets its alarm | `change(step = asked)`, source |
| P2 grant | `begin(request, change)` to the keeper, which reads `entries()`, checks that the source owns the range, picks the target (the next shard number, or the neighbour), issues the `op` and records the grant. The source cuts its `ranges` row at `at` and from that commit on records every written key in `delta` | the grant with `op` and `expect`, keeper; `step = copying`, source |
| P3 copy | One **page** per alarm to the target: first the range's rows in `(point, key)` order, then the keys in `delta` with their current row or their absence | each page, target |
| P4 fence | When the walk is done and `delta` fits one page: commits the range `closed`, round `r`, and flushes | `closed`, source |
| P5 seal | Sends the last page, marked `last = r`. The target applies it and records the seal | `sealed = r`, target |
| P6 commit | `commit(op)` to the keeper, which calls the directory's `split` or `merge` with the recorded `expect` and `op` | the map, directory |
| P7 open | `open(op, r, version)` to the target, which checks `sealed = r` and commits the range `serving` | `serving`, target |
| P8 clean | Only after `open` answered that `serving` is flushed: deletes the moved rows, 4,096 per alarm, then the `ranges` row and `delta`; then `done(op)` to the target, which ends the `op` and deletes its `change` row; then `end(op)` to the keeper; then deletes its own `change` | the lock released, keeper |

**P6 has one precondition, read from the source's database in the
same event:** the range is `closed`, flushed, in round `r`, and the
seal the source holds names round `r`. A seal of any other round moves
nothing.

**A write and its `delta` entry are one transaction.** While a change
is copying, every put and every delete of a key in the moving range
commits its row and its `delta` entry together, and is acknowledged,
durably or not, only after that commit. The store's write path is
changed for it; an entry added after the write would let a kill
between the two lose an acknowledged write, copied in its old value.

P4 to P7 run in one `on-alarm` when every call answers. The keeper's
lock is released last, after the source holds nothing of the range, so
no later change can bring rows into a range still being emptied.

**The `op`** is a number the keeper issues with the grant, from a
counter it flushes; it is never issued twice, and it is the `op` the
directory sees. The request id of P1 is the source's; the `op` is the
keeper's.

**The keeper's calls**, each checked against the caller the host names
(`x-wasmkeep-caller`):

| Call | The keeper | Repeated | Otherwise |
|---|---|---|---|
| `begin(request, change)` | with no grant: checks the change against `entries()`, issues `op`, records `(request, caller, the change's arguments, op, expect, target)` and flushes | the same request from the same caller with the same arguments: the recorded answer | another request while a grant is held: `409 busy`; the same request with other arguments: `409` |
| `commit(op)` | calls the directory with the recorded change, `expect` and `op`; records `committed` with the map version, or `failed` | the recorded answer | an `op` that is not the grant's, or a caller that is not its source: `409 stale` |
| `end(op)` | releases the grant if it is `committed`, `failed`, or cancelled before any `commit`; records `op` as the last ended | the last ended `op`: `ok` | any other: `409 stale` |

The keeper is one actor and makes one directory call at a time, for
the grant it holds, so the directory's memory of one `op` is enough. A shard keeps the highest `op` it has ended. Every
handler a source calls (`page`, `open`, `drop`, `progress`) refuses an
`op` that is not its current change's, and any `op` at or below the
highest it ended. The `incoming` row is created by the page numbered 1
of an `op` above every one the shard has seen, for a range that
overlaps none of its rows; `drop` ends the `op` even when no row is
left. So a call from an ended change that runs late, a first page
included, changes nothing.

**A page** holds at most 1 MiB and 4,096 rows *(chosen, not
measured)*, or one row alone when that row is larger: a value can be
up to the call's 16 MB cap, as in `kv` today, and such a row travels
as a page of its own. The fence needs a `delta` of one page; a `delta`
holding one oversized row counts as one page.
It carries `op`, a sequence number, 16 random bytes as its id, the
cursor it starts after and the cursor it ends at. Three rules:

- **Nothing leaves the source that the bucket does not hold.** The
  source calls `storage.flush` before it builds a page, as ADR 0047
  seals before it sends. Otherwise a batched source could lose a write
  it had already copied, serve the older value, and see the lost write
  come back when the target opens.
- **The target applies a page exactly once, durably.** In one
  transaction: `seq <= have` is skipped; `seq = have + 1` with the
  expected starting cursor is applied (rows written or deleted, `have`,
  `cursor` and `last_id` set); anything else is refused. It then
  flushes, and answers `(have, cursor, last_id, sealed)`. The target is
  the record of how far the copy got; the source keeps none it relies
  on, and after a restart asks with `progress`.
- **A key leaves `delta` only on an answer that names the page that
  carried it** (`last_id` equal to the page's id), in the same event,
  where no write can come between. A page that timed out and ran later
  is applied in order like any other; the source then learns a
  different `last_id`, removes nothing and continues from the target's
  cursor. Sending a key's current row twice is harmless.

Rows the target holds for an `incoming` range are never served, listed
or counted.

**Interrupted changes.** The source's alarm resumes every one of them;
the handler returns `ok` and sets its own retry (250 ms doubling to
5 s inside the closed window, 1 s doubling to 60 s outside).

| Killed or lost | What is left | What happens |
|---|---|---|
| the source, P1 to P3 | the `change` row and, on the target, some pages | The source asks `progress` and goes on from the target's cursor. Writes the source lost were never sent |
| the source, after the `closed` commit, before its flush | the range `serving` again on the restored source; nothing sealed | P3 goes on. The last delta never left |
| the source, P4 to P5, flushed | `closed(r)` | It asks `progress`. `sealed = r`: on to P6. Otherwise it sends the last page again, or reopens ([section 6](#6-the-closed-window)) |
| the source, P6 | `closed(r)`, sealed; the directory changed or not | `commit(op)` again: the directory answers the recorded result for a repeated `op` |
| the source, P7 to P8 | `closed`, the target opened or not | `open` again (it changes nothing the second time), then P8 |
| the target, any step | every page it answered is in the bucket | The source's call fails or times out and is retried. Before the seal the source may reopen; after it, it waits |
| the target, after it committed `serving`, before its flush | `incoming`, sealed, on the restored target | `open` again. Plain writes the target took meanwhile are lost with its node, as ADR 0034 says of any batched actor; a write it made durable made `serving` durable with it |
| the keeper | the grant is in the bucket | `begin`, `commit` and `end` are repeatable by `op` |
| the directory, at P6 | the map before or after | as the source at P6 |

**A commit the directory refuses.** The keeper sends a change only for
the grant it holds, so its `op` is always the latest the directory saw.
A `409` therefore means "not applied, and never will be at this
`expect`". The keeper records the change as failed. This is the one
case in which a sealed change is undone: the directory has answered
that it does not hold it, the target was never opened, so the source
reopens the range and cancels, and `drop` accepts a sealed range.
Outside a restore it is not expected at all.

**Cancel.** `cancel` is accepted by the source until it has seen the
seal. In one transaction the source records the range `serving`, the
round abandoned and the step `cancelling`; it flushes, and serves the
range only after the flush answered `ok`. It then tells
the target to `drop` (the target deletes the incoming rows, a page per
call, then the range row), then `end`. After the seal a change is not
cancelled by a caller: the directory may already hold it.

**A change that does not converge.** Under writes to the moving range
faster than the copy, `delta` never fits one page and the fence is
never reached. After `stall_after` (5 min by default) past the end of
the walk, `status` reports the change as `stalled`, with the size of
`delta`. After `give_up_after` (1 h by default; 0 is never) the source
cancels by itself and the keeper's grant is free again. A change
therefore completes without an operator only while the copy outruns
the writes; otherwise it ends cancelled, and says so.

**`setup(n)`** creates the map and then runs splits one at a time, each
the widest entry (the lowest `lo` among equals) at its midpoint, until
the map has `n` entries. It uses the same protocol; an empty range
copies in no page. The loop is the caller's: run again, it reads the
map and continues. Ranges are equal for a power of two.

### 6. The closed window

**What a client sees.** For a key of the moving range: `503 closed`
from the source from the fence on, and from the target until it opens.
The client waits (50 ms doubling to 800 ms, with jitter), reads the map
again at most once per wait, and tries again for up to `retry_for`
(10 s by default); then the app gets `Closed`. A key of any other range
is not refused. Requests to the source for the range it keeps wait in
its mailbox while an event of the change runs: one page of the copy, or
P4 to P7, which run in one event.

**The copy yields to the ranges the source keeps**
([amendment of 2026-12-17](#amendment-of-2026-12-17-the-copy-yields-a-cheap-status-the-bound)).
After a page of the walk, or a page of `delta` that took every key, sent
while the moving range still serves (`copying`), the source sends the next
one only after three times what that page's event took (the flush before
the page included), at least 1 ms and at most 5 s. Those pages then take
at most about a quarter of the source's time, and the walk is about four
times as long as its own events, plus at least 1 ms a page; under write
load each event's flush is longer, so the walk is slower than four times
the pages alone. A `delta` that does not fit one page is sent without the
wait, page after page, as before: the source is busy for that catch-up,
but the change can still fence while writes to the moving range arrive
faster than one page per gap. A longer walk gathers a larger `delta`
before its first catch-up. A request for a kept range that arrives during a
page still waits for the rest of it (a flush of the source and the
target's durable apply), as before; one that arrives between two pages
does not wait for the copy. The yield bounds the copy's share, not that
wait. Nothing about what a request is
answered changes: a key of the moving range is served (and recorded in
`delta`) until the fence, and refused `closed` from the fence on. From the
fence on nothing waits: the last page and the steps to the target's `open`
run as before, inside the window's budget.

**An estimate, with every node and the bucket answering.** Four waits
on the bucket: the source's flush of the fence, the target's flush of
the last page, the directory's change, the target's flush of
`serving`. In a strict class that is about **0.2 to 0.3 s when each
wait is at its p50** *(derived from the figures in Context)*. In a
batched class a flush can wait for up to three uploads (ADR 0034,
section 4), so up to ten waits: 0.5 to 0.8 s *(derived)*. Add the
calls, and the time the source's alarm waits behind its mailbox. No
p99 is derived: a sum of each wait's p99 is not the window's p99, and
the cells of section 11 measure it. The last delta is one page by
rule, so the window does not grow with the range or with the write
rate; one oversized row makes that page as large as the row.

**The window has a budget, not a bound.**

- **Before the seal: `close_budget`, 5 s by default (1 to 30 s).** If
  the source has not seen the current round's seal that long after the
  fence, it reopens. **One transaction** records the range `serving`,
  the round `r + 1` and the step `copying`; the source flushes it, and
  serves the range only after the flush answered `ok`. A kill at any
  point therefore leaves either `closed` in round `r` or `copying` in
  round `r + 1`, never `serving` with round `r` still current, and a
  seal of round `r` that arrives or is found later meets P6's
  precondition unmet. The next fence waits 1 s doubling to 60 s.
  The budget is checked between steps, so it is not a bound: a flush
  can take most of the event's wall (ADR 0034, section 4), a call that
  does not answer holds the event until its deadline (25 s at the
  default wall), the reopening's own flush must land, and a source
  whose node died is first taken over.
- **After the seal: the target's `open` ends it.** The source does not
  reopen, because the directory may already name the target (a commit
  the directory refuses is the exception, section 5). With everything
  answering that is two waits on the bucket. Otherwise it lasts as long
  as the slowest of: the takeover of the source, the keeper, the
  directory or the target; the source's retry (at most 5 s apart); the
  bucket.

**Nothing bounds it when** the bucket does not answer (no shard makes
anything durable then, and a strict class takes no write either), or a
`peer-held` takeover waits for its witness (ADR 0046, section 3.4).

`stats` on a shard reports each change's closed time, its reopenings
and its pages.

### 7. Callers and routes

The client offers three routes. A wrong route costs calls, never
correctness.

| Route | Calls per request | On a miss | For |
|---|---|---|---|
| `Shape(n)`: the map `setup(n)` builds, computed from `n` alone | 1 | `lookup`, then the shard: 3 | a front: `n` is read with `env.get` |
| `Snapshot(map)`: `Map::lookup` on a copy | 1 | `entries()`, then the shard: 3 | an actor that keeps the map in memory |
| `Directory`: `lookup(point(key))` first | 2 | the same again after a wait | a caller with nothing to keep |

**`Shape(n)` is the front's route.** A map built only by `setup` has a
shape that is a function of its entry count: the order of the cuts and
the numbers of the shards are fixed (shared vectors). A front reads the
count from `env` and reaches the right shard in one call, as long as
every split `setup` started also finished. Growing from
`n` to `2n` with `setup` keeps the map inside that family; until the
`env` value follows, requests for the ranges already cut cost three
calls. A split or a merge made outside `setup` leaves the family for
the ranges it touches: those cost three calls from a front, for good.
So does a split of `setup` that was cancelled or refused: its shard
number is used up, and the cuts after it name other shards than the
shape predicts.

**The directory is read on a miss, never per request**, on the first
two routes. A miss is a refusal: `409 moved` sends the caller to the
map at once; `503 closed` after the client's wait. A caller that holds
a snapshot at or above the refusal's version treats `moved` as
`closed`. So a change makes each caller read the map about once, and
the client's wait keeps a closed window from turning into a burst of
`lookup` calls.

**The `Directory` route puts every request through the directory
actor**, which takes one event at a time and loads the whole map for a
lookup. It is correct and it is the slow route: its ceiling is one
actor's, measured in [section 11](#11-the-workload-and-its-cells) and
stated in the docs.

### 8. The key-value store on a map

`kv::Client::on_map(class, map)` is the fixed-count client's API over a
map: `get`, `put`, `compare_and_set`, `delete`, `list`, the same
options and errors, plus `Closed`. The shard class is
`kv::MappedShard`. A fixed-count `kv` class is unchanged and is not a
map: its shards have no `ranges` table, another hash and other names.

- **Versions.** `kv` promises that a key's version is never reused
  within a shard. Across a move it must hold per key: the last page
  carries the source's version counter, and the target raises its own
  to at least that at the seal. A compare-and-set on a version from
  before the move still loses.
- **Expiry.** `expires_at` moves with the row. An expired row is not
  served on either side; each shard's alarm deletes its own.
- **`list`** asks every shard (`call-many`, 16 at a time). Each answer
  names the ranges it was served from. The client accepts a listing
  only if those ranges cover the whole space once; with a hole or an
  overlap (a change was under way) it waits and asks again. A listing
  is not one moment across shards, as it is not across the fixed
  shards today.
- **No operation spans two keys**, as before.

**What a batched shard may lose** is what ADR 0034 says of any batched
actor, and a change adds nothing to it: a plain write
(`PutOptions::local`) acknowledged and not yet in the bucket is lost
with its node, before, during or after a change. A change never loses
a write the bucket held, and never brings back a write the source
lost, because of the flush before every page. `put` is durable by
default, and a durable write that answered `ok` survives every case of
section 5.

**A shard's class may be `peer-held`.** Its writes then return at the
witness's level, as the class asked. The protocol's own facts do not:
they wait for `storage.flush`, which keeps its meaning there. A fence
or an activation at the witness's level could be lost with two nodes,
and that would be two servers, not a lost write. The cost is that a
change in a `peer-held` class waits on the bucket at each step, as in a
strict one. The directory's class stays strict: its change is
committed with `exec-durable`.

### 9. A restore to an earlier point

A restore is the one event that can break the invariant. It puts each
actor back at its own moment (ADR 0033), and no fact a guest can read
tells a shard that it happened.

- **With no change in progress around the chosen point**, every actor
  of the map comes back agreeing, and nothing is to do. The keeper's
  `status` lists the begin and end times of its last 64 changes, to
  choose such a point.
- **With a change half done at that point**, the source, the target,
  the keeper and the directory can come back on different sides of a
  step. Most combinations are states of section 5 and are resumed. Two
  are not: both shards `serving` the range (the source from before its
  fence, the target from after its activation), and a range whose rows
  are split between a target ahead of its source and a source that no
  longer has them.
- **The same holds for `actor restore` of one shard**, which rewinds
  one actor of a map that kept running.

So after a restore that touched a map, **run `Admin::check` before the
app takes requests**, in this order:

1. **Hold the map.** The app is deployed with the `env` value
   `WASMKEEP_SHARD_HOLD` naming the map *(inferred: an actor reads
   `env` as a front does)*. While it is set, every shard of the map
   answers `503 held` to requests for keys, and its `on-alarm` takes no
   step of a change. `check` and `repair` are the only calls served.
2. **Give `check` an inventory that the restore could not rewind.** The
   restored directory and keeper can omit a shard that still serves (a
   target activated after the point they came back to). So `check`
   takes the highest shard number that exists, from a listing of the
   shard class's actors in the bucket, not from the map. Shard numbers
   are dense, so it visits every shard from `0` to that number.
   Without that number, or when a shard in the sequence does not
   answer, `check` reports what it found and **never answers "clean"**.
3. `check` reports each range served by two shards, by none, held
   `incoming`, or held by a shard the directory does not name, and a
   range lost (A5): a change past its commit that no shard serves.
4. `repair`, then `check` again, then deploy without the hold.

`Admin::repair` applies one rule: **the directory decides who serves,
rows travel only by the protocol, and nothing is deleted outside it.**

- A shard holding a range the directory gives to another, with rows in
  it, is made the source of a move of that range to the shard the
  directory names: the steps of section 5 without P6.
- If both were `serving` and both took writes, no rule can choose
  between them. The range of the shard the directory does not name
  becomes `aside`: refused, kept, never deleted by the module, and
  listed in the report for the operator to export.
- An `incoming` range with no change in progress is **not dropped**:
  it can be the only copy left, when the source finished its cleaning
  and the target alone was put back. If it is sealed and the directory
  names its shard, it is opened. Otherwise it becomes `aside`, kept and
  reported, until a complete copy of the range is serving elsewhere and
  the operator removes it.
- A grant with no source is ended.

One guard needs no operator: the source keeps the count of pages it
removed keys for, and if the target answers a lower `have`, the target
was put back behind the copy and the copy starts again from an empty
target.

### 10. The API

**Rust**

```rust
use wasmkeep_sdk::kv::{Client, MappedShard};
use wasmkeep_sdk::shard::{Admin, Keep, Route};

// The shard class: shards and the keeper are the same code.
wasmkeep_sdk::export!(MappedShard);

// A caller (a front or an actor):
let users = Client::on_map("kv", "users").route(Route::Shape(8));
let version = users.put("user:42", b"Ada")?;
let entry = users.get("user:42")?;

// An operator's route, or the app's own decision:
let admin = Admin::new("kv", "users");
admin.setup(8)?;                         // create, then split to 8 entries
let op = admin.split(lo, at)?;           // the entry at `lo` gives [at, hi) to a new shard
let op = admin.merge(lo, Keep::Left)?;   // the entry at `lo` gives its range to the one before it
let status = admin.status()?;            // the change in progress, its step, its closed time
admin.cancel()?;
let report = admin.check()?;
```

A class of the app's own delegates to `shard::node` (init, the alarm,
the check, the change) and supplies a `Store`: the rows of a range
after a cursor, applying a page, deleting a range. The key-value store
is the `Store` shipped.

**TypeScript** uses the same wire format and shared vectors. Deploy the
mapped store as an internal `kv` class, alongside a `directory` class:

```ts
// kv.ts: shards and the keeper share this class.
import { kv } from "@wasmkeep/sdk";
export default kv.defineMapped();
```

```ts
// directory.ts
import { directory } from "@wasmkeep/sdk";
export default directory.define();
```

In a caller's event (never at module initialization):

```ts
import { kv, shard } from "@wasmkeep/sdk";

const admin = new shard.Admin("kv", "users");
admin.setup(8); // repeat if ShardError.kind is "not-built"
const users = kv.Client.onMap("kv", "users")
  .route({ kind: "shape", count: 8 });
const version = users.put("user:42", "Ada");
const entry = users.get("user:42");
users.compareAndSet("user:42", version, "Ada L.");

// Behind the application's administration access rule:
const op = admin.split(0n, 1n << 59n);
const status = admin.status();
admin.cancel(); // accepted only before the source has seen the seal
// Once the change has ended, merge an entry into its left neighbour:
// admin.merge(entryLo, "left");
```

The default route is `{ kind: "directory" }`. For a retained map use
`.route({ kind: "snapshot", map: admin.entries() })`; a refusal refreshes
that snapshot. `.retryFor(10000)` bounds the wait for ownership refusals.
Only those refusals are retried: a failed write call can already have
applied. Listings contact up to 16 shards at once and accept only ranges
that cover the whole map exactly once; they are not a snapshot across
shards.

Mapped KV versions, expiry timestamps, range bounds and operation numbers
are `bigint`, preserving Rust's exact `u64` values. Keys and values accept
strings (UTF-8) or `Uint8Array`; returned values are `Uint8Array`.
`MapPutOptions` supports `expect`, `ttlMs` and `durable`, and errors throw
`KvError` (including `kind: "closed"`) or `ShardError` for admin calls.
The fixed-count `new kv.Client("kv", 8)` API retains its number versions.

Use `kv.defineMapped({ allow, config })` for a caller access rule and
change settings, or delegate to `kv.mapped`. A custom row store implements
`shard.Store` and uses `shard.node`, `shard.serveWith` and `shard.onAlarm`.
The alarm's returned time must be combined with the application's own
alarm uses. The supplied KV class already combines copying and expiry.

The implemented Rust and TypeScript APIs include setup, split, merge,
status, cancel, `move_boundary` and, from 0.16, the hold, `check` and
`repair` ([amendments of 2026-12-15](#amendment-of-2026-12-15-the-hold-and-check-are-built)
and [2026-12-16](#amendment-of-2026-12-16-repair-is-built)); what `repair`
leaves in a report is acted on
[by hand](../deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check).

Requests use the path prefix `wasmkeep-shard/v1/`, framed with the
SDK's `wire` module. From 0.16 the prefix is frozen: a `v1` caller of any
SDK and release reaches a `v1` shard of any other
([amendment of 2026-12-14](#amendment-of-2026-12-14-the-v1-wire-is-settled)).

**Shared test vectors**, in `crates/wasmkeep-sdk/src/shard/`:

| File | A line is | Checks |
|---|---|---|
| `check-vectors.txt` | a shard's ranges and a point, then the answer | serve, `moved`, `closed` |
| `page-vectors.txt` | a target's `have` and cursor and a page, then what it does and answers | skip, apply, refuse, the seal |
| `step-vectors.txt` | a source's `change` row, the answer it got and the clock, then the next step and alarm | section 5 as a pure function, reopening included |
| `shape-vectors.txt` | an entry count, then the cuts in order and each range's shard; and a key, then the shard `Shape(n)` picks | `setup`, the route |
| `wire-vectors.txt` | a message a caller reads or writes, its body in hex, then what a `v1` decoder reads from it, or `invalid` | refusals and the hint, the mapped store's answers, the admin calls; trailing bytes ignored, short bodies refused (from 0.16) |
| `client-vectors.txt` | an admin answer, a key request's answer, or a hint, then the client's error or what it does | the clients' errors, refusals against answers, the hint (from 0.16) |
| `report-vectors.txt` | what `check` read of the shards, the keeper and the directory, then its report | section 9's analysis (from 0.16) |
| `repair-vectors.txt` | the same, then `repair`'s plan | section 9's rule (from 0.16) |

### 11. The workload and its cells

Written before any run. Three VPS, one node each (OVH VPS-2, 4 vCPU,
8 GB) next to their bucket, one generator per machine sending through
each node's front. A sharded key-value store, strict class, values of
256 bytes, keys uniform over one million, half durable `put` and half
`get`, no retry by the generator beyond the client's own. A **knee** is
the highest step, of 120 s, at which 97 % of the offered requests are
answered with p99 at or below `max(500 ms, 2 × B)`, where `B` is the p99
of durable writes of the cell's value size (256 bytes) made straight to
the same bucket in the same session as the cell
([amendment of 2026-12-17](#amendment-of-2026-12-17-the-copy-yields-a-cheap-status-the-bound);
it was 500 ms alone until then).

| Cell | Shape | What runs | Target |
|---|---|---|---|
| M0 | 1 shard, `Shape(1)` | steps to the knee | none: the baseline, one actor |
| M1 | 16 shards, `Shape(16)` | steps to the knee, then 900 s at half of it | knee at least 8 times M0's |
| M2 | 16 shards, `Directory` | steps to the knee | none: reported beside M0 and M1. It is the route's ceiling, and with ADR 0047's T4 the measurement ADR 0040's open question 5 waits for |
| M3 | M1 at half its knee; a shard holding about 100 MiB is split, then merged back | once each | no key lost, none doubled; every write acknowledged durable is readable at the end through every node; at no moment two shards answer for one key (each answer names its shard and range; a checker reads them). Reported: the closed window, pages per second, refusals, the callers' p99 during the copy |
| M4 | M3, with the source's node killed inside each of P1 to P8, then the target's | sixteen runs each for the split and the merge | the same; the change completes without an operator (the copy outruns the writes at this rate) |
| M5 | M4 in a batched class with plain writes | the same runs | durable writes as M3; plain writes short by at most ADR 0034's bound per kill, each reported; no value read after a later read saw it gone |
| M6 | M3 in a `peer-held` class | if that level is built in the same release | none: reported |

The 8 of M1 is a chosen threshold. The closed window has no target in
this version: it is reported, against the derived figures of
section 6.

### 12. No cluster format, no WIT change

The module uses, from `wasmkeep:actor@0.2.0` as it is: `storage.exec`,
`storage.query`, `storage.flush`, and `storage.exec-durable` where
the key-value store and the directory already use it; `alarms.set-alarm`,
`alarms.get-alarm`; `actors.call`, `calls.call-many`,
`actors.self-address`; the `x-wasmkeep-caller` header; `env.get` in a
front; the wall clock and WASI's random bytes. The directory is used
through its existing operations; `directory.rs` gains none.

No stored format of the node changes, no gate and no capability word
is added, and a rolling upgrade sees nothing. The module's tables and
its wire are the SDK's, versioned by the path prefix.

## The fork: does correctness need a host read path?

**No.** Sharding ships as an SDK module, and a directory read that is
not an event stays a question of speed.

Correctness would need such a path only if a request had to be checked
against the directory to be safe. It does not, in any case a caller can
be in:

- **A caller with an old map** reaches a shard that gave the range
  away: `409 moved`, from that shard's rows.
- **A caller with the new map, before the target opens,** reaches a
  shard whose range is `incoming`: `503 closed`.
- **A front with a count from `env`** that no longer matches the map
  guesses a shard: served if that shard does own the point, refused if
  not.
- **A caller with no map** reads the directory, gets the map before or
  after the change and never half (ADR 0040), and is then in one of the
  cases above.

In each, the answer comes from the one shard whose durable rows say it
serves the point, or it is a refusal. The directory decides where
callers are sent and when a change can no longer be undone; it is never
what stops a second shard from answering.

What the path would buy is speed, in one place: the `Directory` route,
and a front in front of a map that has left the `setup` family. Both
are bounded by one actor's lookups. That ceiling is cell M2, it is
stated in the docs, and the read path is a later release's.

## Consequences

- A hot key space becomes many actors, each strongly consistent for
  its keys, and its shard count can change while it serves.
- A change refuses one range for a time that is short when everything
  answers and has no bound when it does not. Before the seal it gives
  up after a budget of 5 s and tries later; after it, it waits for the
  target.
- Every write to a range being copied also writes one `delta` row, in
  the same transaction.
- Copying costs the source one flush and one call per page, during
  which it runs nothing else, and the target one durable write per
  page.
- Every request pays one read of a small table in its shard.
- The app deploys the keeper with the shard class, and one more
  directory actor per map.
- A front is fast only on a map `setup` built. Elsewhere it pays three
  calls for the changed ranges, or two for all.
- A restore needs `check`, and sometimes `repair`.
- A shard that gave everything away stays in the bucket as a small
  database.

## Alternatives

- **A check against a cached copy of the map, with a version in every
  request.** One less table. A restarted shard has no copy, and a copy
  is what goes stale.
- **The directory as the fence**: the target serves as soon as the map
  names it. Then a source that has not yet heard still serves, and two
  shards answer.
- **The keeper drives the change**, pulling pages from the source and
  pushing them to the target. One place for the state, but every row
  crosses two calls, and the fence would be recorded away from the
  shard that must refuse.
- **No keeper: the map's ownership passed from source to source** with
  the directory's `transfer`. Every change then starts with a shard
  asking another to hand over, and shards call each other in both
  directions.
- **The target applies pages with plain writes and confirms later**, as
  a tree's parent does (ADR 0047, section 3). Faster, and worth it for
  a flow that never ends. A copy ends, and a durable page lets the
  target be the only record of progress.
- **Reads served by the source while the range is closed.** The rows
  are still there. But a restarted source cannot know whether the
  target has opened, and the window is one event of the source anyway.
- **Waiting out the clock skew between the fence and the activation**,
  so that a restore to a time could never bring back both. It adds the
  skew bound to every closed window and does not cover a backup, whose
  actors are copied at different moments.
- **A lookup per request as the only route.** Section 7.

## Docs to change when accepted

A page for the pattern (what a map promises, the three routes, a
change and its closed window, the restore rule),
[Designing for hot actors](../designing-for-hot-actors.md),
the key-value page and the API reference,
[Back up and restore the bucket](../deploy/backup-and-restore.md) (run
`check` after a restore), [benchmarks](../benchmarks.md) once the cells
are run, the ROADMAP item. ADR 0040's open question 5 gains a pointer
to M2.

## Not settled

1. **A restore a shard could see.** A value a guest can read that a
   restore renews would let a shard refuse until checked, and would
   make section 9 a rule of the module instead of a step for the
   operator. It is a host fact, so not in this record. *The host's half
   is built in 0.18, as two headers on calls between actors
   ([amendment of 2026-12-22](#amendment-of-2026-12-22-the-host-says-which-incarnation-calls)),
   and the shards' in the
   [amendment after it](#amendment-of-2026-12-22-a-copy-belongs-to-one-incarnation-of-its-source):
   a shard keeps what it should not delete. Section 9 stays a step for the
   operator.*
2. **A deadline per call.** The budget before the seal is exceeded
   most by a call that does not answer, whose deadline the caller
   cannot shorten.
3. **Pacing the copy.** *Settled in 0.16.1: the copy yields between
   pages
   ([amendment of 2026-12-17](#amendment-of-2026-12-17-the-copy-yields-a-cheap-status-the-bound)).*
   One page per alarm, with the source stopped for
   each. Whether a gap between pages, or several pages per event, serves
   callers better is for M3.
4. **Slowing the writers of a range** whose `delta` never fits one
   page, so that the change converges instead of stalling and giving
   up (section 5).
5. **Several changes at once** on ranges that share no shard.
6. **A hint in the refusal** (the shard the range went to), so that a
   front off the `setup` family pays two calls and not three. The field,
   and the caller that follows it, are settled in 0.16
   ([amendment of 2026-12-14](#amendment-of-2026-12-14-the-v1-wire-is-settled));
   a shard names the target only while its own change row knows it. A
   shard that remembers where its ranges went after the change has
   ended needs a column, so a table version 2, and is not settled.
7. **Moving a fixed-count `kv` onto a map**, and ending a shard that
   owns nothing.
8. **The closed window's target**, once M3 and M4 have reported it.

## Implementation stages

Each stage includes its tests. The Rust module's vectors are the
TypeScript port's specification.

- **K1. The check and the routed client, Rust**, with a map that only
  `setup` on an empty store has built. Proof: `check-vectors.txt`,
  `shape-vectors.txt`, a one-node test with real guests.
- **K2. Split.** Proof: `page-vectors.txt`, `step-vectors.txt`; a model
  test over the pure state machine (source, target, keeper and
  directory as states; a kill of each at every step, lost and late
  answers, a reopening), checking after every step that no point is
  `serving` on two shards and at the end that no key is lost or
  doubled; interrupted-operation tests with real guests, as ADR 0040's
  R4 has.
- **K3. Merge, cancel, `check` and `repair`.** Proof: the same model
  with merges; a test per row of section 9.
- **K4. TypeScript**, from the vectors.
- **K5. The example and the three-node test** with a node killed
  inside each step; then the cells of section 11.

A release may ship K1 and K2 without K3 and say so: a map that splits
and does not yet merge.

## Amendment of 2026-12-14: the v1 wire is settled

From 0.16 the map's wire is an interface between releases, not an
internal of one SDK. No WIT change, host call, format row or gate; the
tables stay at version 1 (`conformance/schema/patterns.json`).

- **The prefix `wasmkeep-shard/v1/` is frozen** as the preview wrote it.
  "Both ends are built from one SDK version" is withdrawn: a `v1` caller
  of any SDK and release reaches a `v1` shard of any other, and an app
  rebuilds its shard class and its callers in any order. A map built by
  the 0.12 to 0.15 SDKs is read as it is. A change of bytes is a `v2`
  prefix beside `v1`, never an edit.
- **Trailing bytes.** A `v1` decoder reads the fields it knows and
  ignores every byte after them: at the end of a message, and at the end
  of a nested body (the keys of a listing, a row in a page). Items past a
  list's count, or past the 16 outcomes and 64 changes a `status` lists,
  are trailing bytes too. A body that ends inside a field it needs is
  invalid. A repeated `begin` is compared on the ask's own bytes. The
  SDKs before 0.16 refuse any byte after the fields.
- **The hint in `409 moved`** (not settled 6). After the version, the
  refusal may carry one optional field, the address of the shard the
  range went to. A shard writes it only when the request carries
  `x-wasmkeep-shard-hint: 1`, since a 0.15 caller reads any byte after
  the version as a malformed refusal and would report a key-value
  `409` (a conflict on a write); the 0.16 clients send the header. The
  hint is advice: the client goes to the shard it names once per
  request, only if it is another shard of the same map, and that shard
  checks its own rows as for any request; otherwise, and after that
  once, the client reads the map as before. An empty or cut-off hint is
  no hint and never makes the refusal invalid. A shard names the target
  from its own rows only: the source's change row, from the directory's
  change until the row is deleted at the change's end. Until the source
  has cleaned the range it answers `closed` there, so in practice the
  hint is sent only in the change's last step (`finishing`), and a front
  off the `setup` family still pays three calls. After that the shard
  does not know; remembering it needs a table version 2. The field and
  the client are settled now so that a later shard can send it more
  often without a `v2`.
- **The clients' errors**, the same in Rust and TypeScript. The admin
  calls: `400` is `Invalid`, `403` `Forbidden`, `409` starting `busy` is
  `Busy`, starting `conflict` is `Conflict`, any other `409` is
  `Refused`, any other status or a failed call is `Call`, an answer that
  does not decode is `Invalid`; `setup` adds `NotBuilt`. The mapped
  store: a shard's refusal is never a request's answer (the client
  follows the map, waits a `closed` out, and reports `Closed` after its
  retry time); otherwise a write's `409` is `Conflict`, a read's `404` is
  no entry, and any other status but `200` is `Refused`.
- **The specification** is the vector files of section 10, two of them
  new: `wire-vectors.txt` and `client-vectors.txt`.
  `conformance/patterns/README.md` lists them for other SDKs.
- **Across releases**, `crates/wasmkeep-server/tests/shard.rs` runs one
  node with a shard class, keeper and directory built from the published
  0.15.0 SDK and a caller built from this one, and the other way round:
  setup, every route, compare-and-set conflicts, a listing, and a split
  under writes.

## Amendment of 2026-12-15: the hold and `check` are built

Section 9's first three steps, as built in 0.16. No WIT change, host call,
format row or gate; the tables stay at version 1.

- **`env` in an actor.** An actor reads the class's configuration with
  `env.get` as a front does (`actor-base` imports `env`; the server's
  tests read it from an actor), so the inference of step 1 holds.
- **The hold's scope.** `WASMKEEP_SHARD_HOLD` lists map names separated by
  commas or spaces, or `*`; the keeper is never held. A held shard answers
  `503` with a text body starting `held` to requests for keys and to
  listings, and to `start` and `cancel`. The body is not a tagged
  refusal: a caller of any SDK reports it as refused (`Refused`), never
  waits it out as `closed`. Its alarm takes no step of a change and
  deletes nothing (no expiry), and looks again every 10 s. Besides
  `check`, it serves `status`, `inspect` and the calls a change makes
  between shards (`page`, `progress`, `open`, `drop`, `done`): a held
  source sends none, and a late one is the protocol's. The hold belongs in
  the deployed configuration, not in one node's `--env` file.
- **`inspect`**, a new shard call: whether the hold names the shard's map,
  its map version, the highest `op` it has seen and ended, its ranges with
  their rows and bytes (the store's new `Store::size`, `None` by default)
  and its change row. It is what `check` reads, and where
  `Admin::status` takes each shard's size: the existing `status` answer
  is unchanged, since the SDKs before 0.16 refuse a byte after its fields.
- **The inventory.** No `wasmkeep` command printed a class's actor names:
  `actor where` needs the names, and the inspector is a local page. So
  `wasmkeep actor list TENANT/APP CLASS [--map MAP]` lists the common
  prefixes of the class's history folder (every page of the listing) and,
  with `--map`, prints the map's shards and the highest number. A name
  shortened with a hash cannot be read back and is an error, never
  skipped.
- **`check`'s report** is a pure function of what it read
  (`report-vectors.txt`, the specification for every SDK). Its lines:
  `two`, `none`, `incoming` and `unnamed` as step 3 says; `grant` (the
  keeper's grant whose source has no change), `ungranted` (a source's
  change the keeper does not hold), `orphan` (a target's change no source
  names); `no-number`, `silent`, `no-keeper`, `no-map` and `beyond` (the
  map names a shard above the number). A range moved by a change every
  side agrees on is not `none`; that change (`change`), an `aside` range
  and a shard the hold does not name (`not-held`) are reported and leave
  the report clean. `clean` is computed from the number and the lines,
  never set.
- **`move_boundary(lo, at)`**: a split, then a merge. Moving the boundary
  after the entry at `lo` left splits that entry at `at` and merges the
  new entry into its right neighbour; moving it right splits the next
  entry at `at` and merges its lower part into the entry at `lo`. Run
  again, it reads the map and the keeper's last change: after the first
  half of a left move the map looks like a plain split, told apart by the
  last change (the entry at `lo`'s shard gave the entry at `at` its
  range) and a right neighbour of the entry at `at`. A plain split by
  that shard at that point, followed by `move_boundary`, therefore reads
  as its first half.

## Amendment of 2026-12-16: `repair` is built

Section 9's fourth step, as built in 0.16. No WIT change, host call,
format row or gate; the tables stay at version 1. A shard's `change` row
can hold a new `kind`, `move`, which the SDKs before 0.16 read as a
corrupt row: a shard class that a repair has touched runs the 0.16 SDK.

- **The plan is a pure function** of `check`'s report
  (`repair-vectors.txt`). It is refused when the report is incomplete (no
  number, an actor silent, the map naming a shard past the number) or a
  shard is not held. Its steps, in order: the keeper's counters raised past
  every `op` a shard has seen or ended and the keeper lists, and past the
  highest shard number (`raise`); a grant with no source ended
  (`abandon`); a target's `open` change no source names ended; a source's
  change the keeper does not hold taken over (below); each `incoming`
  range no change brings opened if sealed by its last page and named by
  the map for all of it (every other shard serving some of it set aside
  first), set aside otherwise, its orphan change ended with it; of a range
  served by two, the part each shard the map does not name serves set
  aside; a range one shard serves and the map gives to another moved
  there if that shard holds nothing of it and is in no change, set aside
  if it holds some.
- **A move** (`kind` `move`) is a change without P6: the keeper grants it
  only while the map is held, for a range lying in one entry that names
  another shard, with no directory change; the source records the map's
  version from the grant as the activation's. It is the one change a held
  shard's alarm steps. One runs at a time; the repair waits for it, then
  checks again.
- **A source's change put back against the others** is taken over so that
  it ends under the hold (it becomes a `move`):
  - fenced (`closed`, `sealed`), its target having opened that op (an
    open change of it, or the op ended there while it serves the range:
    a target's ended `op` is a watermark that a drop raises too), or
    named by the map, not past that op, and knowing it or holding nothing
    of the range:
    on from its commit, never reopened; a target serving the range under
    another history (it would refuse the copy) has the change forgotten
    instead (`check` reports a source put
    back into its closed window behind an activated target as `behind`,
    which blocks, since a reopening would make two servers); a map put back
    before the commit then has the target's range moved back by the
    protocol;
  - past its commit, the keeper or the map put back: it finishes;
  - before its fence, its target activated: the change row is forgotten,
    and its range set aside in the same step when the map does not name
    the source;
  - otherwise, when the keeper does not hold it or it is `behind`,
    cancelled by the protocol;
    one still asking for a grant the keeper does not hold (or whose target
    is activated) is forgotten.

  The keeper's `end` answers for an `op` below its raised counter, and
  a request counter starts past the clock (`max(asks + 1, now)`), so a
  shard put back asks past what the keeper saw.
- **The keeper checks the directory's answer** at P6: the map it returns
  must hold the change (a split's new entry, a merge's entry gone).
  Otherwise the change is recorded failed, as a refusal. A directory put
  back by a restore can remember, as its last, an `op` a keeper put back
  issues again; it would answer that change's map without applying this
  one.
- **The guard** of the last paragraph of section 9: the source counts the
  pages whose answers named them (and removed `delta` keys for); a target
  that answers a lower `have`, an `open` refused as not sealed, or no
  change at all, was put back behind the copy. The source empties it
  (`reset`, a page of rows per call, never an opened range) and copies
  again from the start; a source past its seal stays closed and seals
  again, and never reopens, since the map may name the target.
- **What no rule can choose stays the operator's**: two ranges set aside
  where the map names neither, and a range whose only copies were set
  aside, which `check` then reports served by none. The module never
  deletes an aside range; removing one is not in this version.

## Amendment of 2026-12-17: the copy yields, a cheap status, the bound

From the 0.16 cells M0, M1 and M3 (issue #727). No WIT change, host call,
format row or gate; the tables stay at version 1 and the `v1` wire is
unchanged.

- **The copy yields** (section 6, not settled 3). The host delivers an
  alarm through the actor's mailbox in arrival order, as it does a
  request. Until now the source asked for its next alarm at once after
  each page, so during a copy its mailbox was never idle: every request
  for a range it keeps waited for the page ahead of it, and under load a
  cycle grew to a page plus everything that arrived while it ran. In M3
  the source's whole range, the half it kept included, was slow for the
  length of the copy. Now, after a page of the walk, or a page of `delta`
  that took every key, the source records in its change row's `retry_at`
  (an existing column) the time of the next page: three times what the
  event took up to the page's answer, at least 1 ms and at most 5 s after
  it. A wake of the same instance before then (the store's expiry, a
  request that finds no alarm) waits too; a source taken over usually
  pages at once, since the row saved after a page reaches the bucket only
  when something flushes it. A `delta` that does not fit one page is sent
  at once, page after page: pacing it too would divide by four the write
  rate to the moving range at which the change can fence, and above that
  rate `delta` would never fit, so the change would report `stalled` and
  give up after copying for nothing. A held shard (a repair's move) does
  not wait: it serves no key, so there is nothing to yield to. The rule is
  a pure function (`page_gap` in Rust, `pageGap` in TypeScript), in
  `step-vectors.txt` with the `wait` it causes. `give_up_after_ms` counts
  from the last page while the walk runs, so a value at or below about
  four times a page's event would now cancel every walk.
  - *What it does not change.* The gap moves when the next step runs,
    never which step it is or what any request is answered: every step is
    decided from the row at the alarm, and an alarm could already come late
    or be lost (section 3), which the model tests exercise. A write to the
    moving range during the copy is served and recorded in `delta` until
    the fence, refused `closed` from the fence, and sent on by the map after
    the commit, as before. Nothing waits from the fence on (a walk again
    after a reset, the last page), so the closed window's budget is spent
    as before, and `delta` converges at the same write rates as before.
  - *What it bounds, and what it does not.* The yield bounds the copy's
    share of the source, not the wait of a request that arrives during a
    page: that request still waits for the rest of the page's event (a
    flush of the source, and the target's durable apply). With a steady
    stream of requests that do not wait for each other, about one in four
    arrives during a page. Whether the kept range then stays within
    section 11's bound at M3's rate is what M3 measures.
  - *Why not a refusal.* The kept range could have been answered with a
    `503` and a delay while a page runs. A 0.16.0 client waits out only the
    refusals it knows (`409 moved`, `503 closed`); any other answer from a
    shard reaches the app as an error. So no new body: if yielding is not
    enough, the fallback is `503 closed`, which those clients already wait
    out.
  - *A test on a node* (`crates/wasmkeep-server/tests/shard.rs`) holds
    each page 200 ms at the target while one client writes and reads the
    range the source keeps, one request about every 20 ms, during a split:
    the copy must last at least eight pages, at most one request per page
    event (plus four) may take 100 ms or more, and at least three must be
    answered per page event. With the next page due at once, nearly every
    request waited for a page. A model test sends writes to the moving
    range faster than one page per gap drains them: the change fences only
    because a `delta` that does not fit goes at once.
- **A cheap status.** `Admin::status` asks the keeper, the source, the
  directory, and then every shard for `inspect`, each of which counts its
  rows; a poller every 200 ms timed out once the writers started.
  `Admin::summary` (`summary()`, `Summary()`) reads the keeper's `status`
  and the directory's map and asks no shard, so it stays cheap while the
  shards are loaded or one of them is copying. `Admin::sizes` is each
  shard's count on its own, and `Admin::source` the summary with the
  source's view of the change (one call more, to the source, which can
  wait for one page; no size). `status` keeps its meaning: `source` and
  the sizes. The summary's two reads are made one after the other, so
  around a commit the keeper and the map can each be on either side of
  it. In Rust, TypeScript, Go and Python; no new route, so callers and
  shards of any 0.16 release mix.
- **The hint reaches the shard** (#738). The host dropped every name of
  its `x-wasmkeep-` range from a call between actors but the four
  key-value and queue names, `x-wasmkeep-shard-hint` included, so through
  a node no 0.16 shard saw the request and none ever named the target.
  The host now keeps that name too (ADR 0023, the note of 2026-12-17). A
  test on a node holds a source in its last step and checks that a request
  with the header gets `409 moved` naming the target, one without it does
  not, and a client holding the old map is served by the target.
- **Which shard answered, and under which version.** A cell's checker
  must see that no key was answered by two shards under one map version,
  nor under a lower version after a higher one, so every answer the app
  passes on names both. A shard adds to every key request it served (never
  to a refusal) the response header `wasmkeep-shard-version`: the version
  of the range that served it, read from its own rows in the same event as
  the check. A source serves the moving range under the old version until
  the fence; the target serves it under the change's version from its
  `open`, and the source raises its own ranges to that version when it
  cleans; so a key's versions only rise, and one version has one server. It
  is a header, not a byte of the `v1` body, so callers of every release
  ignore it, and it lies outside the `x-wasmkeep-` range, which the host
  drops from an answer to a call. The map client keeps the last answer's
  shard (the one it called) and version: `MapClient::last_answered` in
  Rust, `lastAnswered()` in TypeScript, `last_answered()` in Python;
  `LastAnswered()` in Go names the shard only, since a Go `call.Caller`
  returns no headers. A shard before 0.16.1 sends no version.
- **Section 11's bound.** Every write of a strict shard is a durable
  write to the bucket, so a durable `put`'s p99 through the shard cannot
  be lower than the bucket's own, and a request may also wait behind the
  shard's previous write. In the 0.16 cells the bucket alone answered a
  durable write in 0.42 s at p99 (#727), which left a 500 ms bound almost
  no room for the app actor, the shard and the queue. The bound becomes
  `max(500 ms, 2 × B)`, `B` the bucket's own p99 for a durable write of the
  cell's value size (256 bytes), measured in the same session as the cell,
  so the cells
  measure the shards and not the bucket. It is written here, before the
  0.16.1 cells; the other thresholds of section 11 are unchanged.

## Amendment of 2026-12-18: a map that reshards itself, by size

Accepted with this amendment; not built. It is what the build starts
from, and it is amended again "as built". Until now "nothing reshards by
itself" (Decision), and section 5 says of who starts a change: "Never
the system". Both sentences now hold **unless the map's keeper was given
a policy with `Admin::auto`**. No WIT change, host call, host change,
cluster format row or gate; every `v1` route and its bytes stay as they
are. Statements marked *(to verify)* are for the build's first hours and
are corrected here when it knows. The keeper's alarm, the policy's rows,
how a source knows a change is automatic, the routes and the policy's
check were read in the code before the build, and are settled below.

**The rule in one line.** With a policy, the keeper reads the size of
every shard at an interval, and when a shard is too large or two
neighbours are small enough it asks for one split or one merge, exactly
as an operator would. Off unless asked for; one change at a time; it
stops and says why rather than insist.

### A1. An automatic change is an ordinary change

The keeper starts an automatic change by sending `start` to the source
shard, the call `Admin::split` and `Admin::merge` send. From there it is
section 5 unchanged: the source records its intent (P1), asks the keeper
for the grant with `begin` (P2), copies, fences, seals, commits through
the keeper, opens the target and cleans. In particular:

- **No shortcut at the keeper.** The keeper does not grant itself
  anything when it decides. The grant is issued at the source's `begin`,
  checked against `entries()` as for any change. If an operator's change
  took the grant in between, the automatic one is answered `409 busy`
  like any other and is dropped.
- **The invariant and its two facts are untouched** (section 4). So are
  the closed window and its budget (section 6), the copy's yield, the
  page rules, every row of the interrupted-changes table, and what a
  batched or `peer-held` shard may lose (section 8). A kill of any node
  inside any step of an automatic change is a row of that table.
- **`cancel` cancels it**, until the source has seen the seal, as any
  change.
- **It is listed like any change**: in `status`, in `summary`, and in
  the keeper's last 64 changes, marked as automatic.
- **The source says it is automatic, at `begin`.** `start` takes no id
  from its caller (the request id is the shard's own counter, returned
  only in the answer), so the keeper cannot tie a later `begin` to its
  decision by itself: the answer can be lost, or the call can run late.
  The source knows (its row of A8 is written with the change row), and
  sends a mark in bytes after `begin`'s ask. The keeper already ignores
  bytes after the ask and keeps them out of the arguments a repeated
  request must match, so the dedupe is unchanged and a 0.16 keeper reads
  such a `begin` as any other. The keeper records the granted `op` as
  automatic, in a table of A8 keyed by `op`, in the transaction of the
  grant. A `begin` without the mark is an operator's.
- **One at a time** per map: the keeper's one grant already says so.
  Several changes at once stay not settled (5).

What is new is only who decides, when, and what stops the deciding.

### A2. The policy and its defaults

`Admin::auto(policy)` records the policy in the keeper, durably
(`exec`, then `storage.flush`), and sets the keeper's alarm.
`Admin::auto(off)` records it off. Both are behind the app's own access
rule, as the other admin calls are.

| Field | Default | Meaning |
|---|---|---|
| `interval` | 5 min (1 min to 1 h) | Time between two readings |
| `split_above` | 64 MiB (at least 1 MiB) | A shard whose serving ranges hold more bytes than this is split |
| `merge_below` | a quarter of `split_above` (16 MiB); 0 is never | Two neighbours whose bytes together are under this are merged |
| `merge_after` | 6 readings in a row (25 min from the first) | For how long the pair must have stayed under it |
| `gap` | 10 min (at least one `interval`) | Least time from the end of any change of the map, automatic or not, to the start of the next automatic one |
| `max_shards` | 64 *(chosen)* | No split while the map has this many entries |
| `min_shards` | the map's entry count when the policy is set | No merge while the map has this many entries or fewer |
| `reopen_limit` | 3 | An automatic change whose closed window was reopened this many times is cancelled (A4) |
| `max_numbers` | four times `max_shards` | No reading once the keeper's next shard number passes this: each reading asks every number below it (A3). `auto` is refused if it is below the keeper's next number |

Sizes are bytes of the app's rows in `serving` ranges, as `inspect`
reports them (`Store::size`). A store that reports no size (`None`)
cannot have a policy: `auto` is refused. `auto` is also refused unless
`merge_below` is at most half of `split_above`, and `min_shards` is at
most `max_shards`, itself at most the directory's entry limit. Asking
`auto` again after a stop, with `min_shards` left to its default, sets
it to the map's entry count at that moment.

**Why a policy does not flap.** A split happens above `split_above`
and leaves two shards holding more than `split_above` together, so more
than twice `merge_below` by the bound above: they are not merged back.
A merge leaves one shard under `merge_below`, at most half of
`split_above`: it is not split again. With the defaults the margins are
four times and a quarter. A pair must also stay small for `merge_after`
readings in a row (six: 25 minutes from the first to the last), and two
automatic changes are at least `gap` apart.

**Only size.** A shard has no counter of its request rate, and none is
added. A shard that is hot and small is not split by this policy; an
operator's `split` still is the answer. Whether size alone is enough is
what cell M7 reports.

### A3. A reading, and what it decides

The keeper's alarm runs the policy. (A keeper holds no rows of the app
and no expiry, so its one alarm is free: today the keeper's `on-alarm`
finds no change row and no served range, and does nothing.)

**The alarm is never left unset while the policy is `on`.** A keeper
of 0.16 clears its alarm at its first `on-alarm`, so a rollback across
one interval, or any lost alarm, would leave the state `on` and no
reading ever again. So any event of the keeper (`init`, `begin`,
`commit`, `end`, `status`, `policy`, `auto`) that finds the state `on`
and no alarm pending sets the alarm to now, as section 3's rule does
for a source's change row. A last reading older than two intervals
counts as missed: the `merge_after` counts start again.

At each `interval`, in `on-alarm`:

1. **If the map is held** (`WASMKEEP_SHARD_HOLD` names it, read with
   `env.get`): stop, reason `held` (A4).
2. **If the keeper holds a grant** (a change is in progress, anybody's):
   do nothing and look again at the next interval. **The keeper reads no
   shard while it holds a grant** (A6). A reading skipped so counts as
   missed for `merge_after`, without counting toward `silent`.
3. **Read.** `entries()` from the directory, then `inspect` on every
   shard from `0` to the keeper's next shard number less one
   (`call-many`, 16 at a time, where the seam has it; one at a time
   otherwise). Before its first call the keeper records the reading as
   begun and sets its alarm for the next interval, so a reading that
   fails or outlives its event is retried at the interval and not at
   once. It abandons the reading at the first call that reaches its
   deadline. A reading in which a shard does not answer, that does not
   finish in the event, or that is found begun and not finished, is a
   **missed** reading: nothing is decided from it, and counts of
   readings in a row (`merge_after`) start again. Three missed in a
   row: stop, reason `silent`. The counts are kept per pair, by both
   entries' `lo` and shards, and start again when the map's version
   changes. **A reading's cost** grows with the keeper's next number,
   not with the map's entries: every split uses a new number, a merge
   retires one without reuse, and each reading wakes every retired
   shard. Each `inspect` counts the shard's rows (the cost `summary`
   was built to avoid), and `middle` is another scan. A keeper whose
   next number passes `max_numbers` stops, reason `too many shards`;
   the operator raises `max_numbers` with `auto` to go on, knowing a
   reading's cost. Cell M7 reports the stall of a reading.
4. **Check what was read** (A5). Anything reported: stop, reason
   `check`, with the first line.
5. **Decide**, if `gap` has passed since the last change ended, and
   nothing is in flight: **decide nothing** (`waiting`) when any shard
   read shows a change row, `asked` included, or when the keeper's last
   decision has been neither granted, nor refused, nor found absent from
   its shard's reading. A `start` whose `begin` is late (it waits for a
   flush, or is retried after a `503`) is so never followed by a second
   automatic change on the reading from before it.
   - **Split** the largest shard above `split_above` (the lowest `lo`
     among equals), if the map has fewer than `max_shards` entries. The
     keeper asks that shard for the **middle of its bytes** (`middle`,
     a new route of the shard) in its largest entry, if it owns several:
     the smallest point `at` above the entry's `lo` such that the rows
     below `at` hold at least half of the entry's bytes, read from the
     store's index on `(point, key)`. If that `at` leaves no row at or
     above it, `at` is the highest point that holds a row. Only when
     every row of the entry is at one point (one key holds the shard's
     bytes, or keys whose points are equal) can nothing be split: stop,
     reason `one key`. A store that names no middle cannot have a
     policy, as one that reports no size. Keys spread evenly over points
     (a point is a hash of the key), so the middle of the bytes is near
     the middle of the range unless rows differ much in size. Otherwise `start(split, lo, at)` to that shard.
   - **Otherwise merge** the adjacent pair with the fewest bytes
     together, among the pairs that have been under `merge_below` for
     `merge_after` readings in a row, if the map has more than
     `min_shards` entries. The smaller of the two gives its range to the
     other (`Keep::Left` or the opposite), so the smaller half is what
     is copied. A shard that owns several entries is read per entry.
   - **Otherwise nothing.** At `max_shards` with a shard above
     `split_above`, the status says `at max`; that is a state, not a
     stop.
6. **`start` is the last call of the event.** The keeper records the
   decision (the change, the reading it came from, the time) before it
   sends it, and sets its alarm for the next interval. A `start` refused
   three readings in a row (for example "this shard does not serve that
   entry") stops the policy, reason `refused`, rather than ask again for
   ever.

A split is always preferred to a merge. A reading decides at most one
change. `Admin::auto(off)` and a stop take effect at the next alarm at
the latest: a change already started finishes unless it is cancelled.

### A4. When it stops, and what the status says

A policy is in one of three states, recorded in the keeper:

| State | Meaning |
|---|---|
| `off` | No policy, or `auto(off)`. The keeper's alarm is not set |
| `on` | Readings run. The status adds what the last one found: `idle`, `waiting` (a change in progress, or `gap` not passed), `at max`, or the change it started |
| `stopped: <reason>` | Readings do not run and the keeper's alarm is not set. **Only `Admin::auto(policy)` starts them again**; nothing restarts by itself |

The reasons of a stop:

| Reason | When |
|---|---|
| `held` | The map is held (section 9). After a restore the operator runs `check`, `repair` if needed, removes the hold, and then asks for the policy again |
| `check` | The reading found one of the findings A5 lists: a line `check` would report, an `aside` range, or `rewound`. The first line is kept |
| `silent` | Three readings in a row missed a shard |
| `one key` | A shard is above `split_above` and every row of its largest entry is at one point |
| `refused` | The shard refused the keeper's `start` three readings in a row |
| `too many shards` | The keeper's next shard number passed `max_numbers` (A3) |
| `reopened` | An automatic change reopened its closed window `reopen_limit` times. The source cancels it itself at that reopening, as `give_up_after` cancels a change that does not converge. The keeper's `start` carries the limit after `start`'s `v1` fields; the source keeps it in a row of a table of its own (A8), keyed by the change row's `request` and written in the same transaction as the change row. A row whose request is not the change row's is ignored and deleted, so a row left by a rollback (a 0.16 shard finishes the change and deletes its change row, not this one) never limits a later operator's change. Not a value of the change row's `kind`: a shard reads an unknown `kind` as a corrupt row. A 0.16 shard ignores bytes after `start`'s fields, runs the change with no limit and sends no mark at `begin`, so the keeper lists that change as an operator's and no stop follows it; only a merge can reach such a shard, since it has no `middle` |
| `not committed` | An automatic change ended any other way than committed: cancelled by a caller, given up as `stalled`, refused by the directory. An operator who cancels an automatic change does not want the next reading to start it again |

So every automatic change that does not commit stops the policy. The
keeper learns it at `end(op)`, which is already "released before any
`commit`". The source sends the outcome (`done`, `cancelled`,
`gave up`, `reopened`) in bytes after `end`'s `op`, which the keeper of
0.16 ignores; the keeper records it with the stop, in the transaction
that releases the grant. No call from the keeper to the source is
needed for the reason, and a stopped policy, whose alarm is not set,
needs none.

**Where it is read.** `Admin::summary` (the cheap status of the
amendment of 2026-12-17) gains the policy's state, its fields, the time
and sizes of the last reading and the reason and time of a stop. It
still asks no shard. The keeper's existing `status` answer keeps its
bytes, since the SDKs before 0.16 refuse a byte after its fields: the
policy is read on a **new route of the keeper beside the `v1` ones**,
`policy`; a keeper built before this amendment has no such route and
its class answers `404`, which the client reads as `off`. `Admin::auto`
sends the keeper's `auto`; the shard's `middle` and the `aside` call of
A8 are new routes too. No existing route changes, so
callers and shards of 0.16 and later keep mixing; a shard class whose
map has a policy runs the SDK that has these routes.

### A5. What the keeper can check, and what it cannot

`check` (section 9) needs an inventory that a restore could not rewind:
the highest shard number, from a listing of the bucket. The keeper has
no listing. It runs `check`'s own analysis on its reading, with its
next shard number less one in place of the listing's highest, its own
status and the directory's map, and stops on:

- any line that makes `check` unclean (`two`, `none`, `lost`, `stale`,
  `unnamed`, `beyond`, `incoming`, `ungranted`, `orphan`, `behind`,
  `grant`, `no-map`), except `silent`, which is a missed reading (A3);
- an `aside` range, which `check` reports without blocking: the policy
  does not change a map that holds rows nobody serves (A8 says how an
  operator clears one);
- a shard that has seen an `op` at or above the keeper's next one
  (`rewound`: the keeper was put back, and its counters are behind what
  the shards saw).

The analysis already reads a change in progress as such: a source's
row in `asked` (no `op` yet), and a source `finishing` or `cancelling`
whose `op` the keeper has ended, are not findings. So a reading taken
between an operator's `start` and its `begin`, or between the keeper's
`end` and the source's last write, does not stop the policy.

`rewound` reads a shard's `seen` and the `op` of its change row: a
keeper's grants and a repair's `raise` keep both below the keeper's
next `op`, so either at or above it means the keeper was put back. A
keeper put back alone after a later change is always caught, as
`ungranted` or as `rewound` once that change's source recorded its
end.

This is not `check`, and some states it cannot see at all:

- **A grant no source drives.** The keeper reads no shard while it holds
  a grant (A6). A keeper put back with a grant, or a source put back to
  before the `start` of the change the keeper granted, leaves a grant
  that nothing ends: the policy answers `waiting`. Once the grant has
  been held longer than the source's `give_up_after` and 15 minutes
  more, it stops (`check`, line `grant`).
- **A target put back behind a source past its commit**
  ([#786](https://github.com/WasmKeep/wasmkeep/issues/786)). The source
  has cleaned its rows (`cleaning`, `finishing`); the target, put back
  to before it opened the range, serves none of it. `check` reports the
  range `lost <source> <op> <range>`, which blocks: the map is never read
  clean while those writes are missing. The policy, which reads no shard
  while it holds a grant (A6), waits under the source's grant and stops
  on the `grant` line once it has been held past `give_up_after` and 15
  minutes more. A source still `cleaning` deletes no more of its rows:
  each batch sends `open` again first, and a target that has not opened
  the range refuses it, so what the source still holds stays to export
  or to copy again. Two cases are not lost. A target holding the copy sealed in the source's
  round has every row: `check` reads the change in progress, and the
  source, whose `done` is answered `not open`, sends `open` again. A
  source still `committed` holds its rows: its `open` is refused as not
  sealed (or the target knows no such change) and it copies again
  (section 9's guard). A target put back further, to a point where it
  served the range itself (a merge's target before the split it merges
  back), serves the rows of that point, holds no row of the change and
  has not ended it, and refuses the source's copy, whose range overlaps
  its own: `check` reports the range `stale <source> <op> <range>`,
  which blocks, from the source's seal on. The writes of a lost range come back only from a
  restore: the target to after it opened the range, or the source to
  before its cleaning, where it is `committed` and copies again. Which
  is why the hold comes before any restore.
- **A keeper put back** when no shard it reads saw a later `op` can have
  a next number below a shard that still serves, and will not see that
  shard.

Beyond those: A keeper put back to a moment when
the policy was `on`, after an operator turned it off, runs it again if
no change was granted since. A rewound keeper's `plan` can also name as
target a retired or never-read shard number and issue an `op` again;
the target's first page refuses an `op` it has seen and the keeper's
`holds` refuses a map that does not hold the change, so such a change
never commits, and the policy stops `not committed`, after up to
`give_up_after`. **With a policy on, hold the map before any restore
that touches it, `actor restore` of one shard included, then run
`check`, as section 9 says. The hold stops the policy.** The rule rests
on the hold, never on the policy's own check. The policy's own check exists so that a map that already
disagrees with itself is never changed further by a decision nobody
took.

### A6. Calls: one direction more, and why no two actors wait on each other

Section 3 says no handler but the keeper's makes a call, and that the
keeper calls only the directory. With a policy the keeper also calls
shards, from its alarm:

| Who | Calls | In which event |
|---|---|---|
| the keeper, with a policy `on` and **no grant held** | the directory (`entries`); every shard (`inspect`); one shard (`middle`, then `start`) | `on-alarm` only |

A source calls the keeper (`begin`, `commit`, `end`) from its own alarm.
The two directions could make a source and the keeper wait on each
other: ADR 0025's second failure, which section 3 excluded by having no
cycle. It is excluded here by the grant:

- The keeper reads only while it holds no grant, and the check is made
  in the same event as the reading. With no grant no change is past P2
  (unless the keeper was put back by a restore, which A5 stops on), so
  no source is sending `commit`, and `end` is sent only by a source
  finishing a change whose grant the keeper still holds. A source that
  repeats an `end` already answered (its answer was lost) is the one
  exception: it waits for the reading like any caller of the keeper, and
  the reading waits for its `inspect` only if that shard is in the same
  batch: the collision of the last point below, with the same bound.
- `start` is the last call of the keeper's event, and a shard's `start`
  handler makes no call. The source's `begin` is sent from its alarm,
  after the handler returned; the keeper's event has ended or is ending
  with no call left to make.
- **One collision remains, and it is bounded.** A shard's alarm can
  send `begin` at the moment the keeper's alarm calls that shard
  (`inspect`, `middle` or `start`): after an operator's `start`, or
  when a source retries a `begin` answered `503`. Each waits in the
  other's mailbox until a call's deadline (the event's wall less 5 s:
  25 s by default), then both fail: the source retries by its alarm's
  backoff, and the keeper abandons the reading at that first deadline
  (A3) and reads again at its next interval, as a missed reading.
  Requests to that shard wait for that time, once per reading at most.
  It needs a `begin` sent within the seconds of a reading, with a
  policy on. A keeper put back by a restore while a source retries
  `commit` or `end` against it can meet this at every reading; the
  stop then reads `silent` where `check` would say `ungranted`, which
  is why the docs say to hold a map before a restore. A repair's
  `raise` and `abandon` come from `Admin`, not from a shard, and add no
  cycle. A deadline per call
  (not settled 2) would shorten it; until then the docs say to turn the
  policy off, or to expect `409 busy` and at worst this wait, when
  changing a map by hand under a policy.

A shard still calls another shard only as the source of the granted
change.

### A7. Routes

An automatic split is a split made outside `setup`. It takes the ranges
it touches out of the `Shape(n)` family (section 7): a front that routes
by `Shape(n)` pays three calls for keys of those ranges, for good, and
`n` no longer describes the map. **A map with a policy should be reached
by `Snapshot` (an actor that keeps the map) or `Directory`**; the docs
say so where they describe `auto`. A hint in the refusal (not
settled 6) still helps only in a change's last step.

### A8. The API

```rust
let admin = Admin::new("kv", "users");
admin.auto(Policy::default())?;                       // by size, the defaults of A2
admin.auto(Policy { split_above: 256 << 20, max_shards: 32, ..Policy::default() })?;
admin.auto(Policy::off())?;
let summary = admin.summary()?;                       // .auto: Off | On { .. } | Stopped { reason, at }
```

Rust first; TypeScript from the vectors (`policy-vectors.txt`: a
policy, a reading, the last change and the clock, then the decision or
the stop: A3 as a pure function). The Go and Python `shard.Admin`
clients gain the two calls and the summary's field.

**The policy's rows.** The policy, its state, the last reading, the
count of readings each pair stayed small and, on a source, the reopen
limit of its automatic change are rows of **a pattern of their own**,
`shard.auto`, version 1, in tables of their own, created by every
keeper and shard of this SDK at `init`. The keeper's and the shard's
tables stay at version 1 and change in nothing. Not a version 2 of
`shard.keeper`: `wasmkeep_schema` has no migration step (a form's
record is written only when its tables are created, and a later version
is refused), so a version 2 would need one, and would make an SDK of
0.16 refuse every keeper after a rollback, maps with no policy
included. Unlike the first forms, this one is written on an existing
database: a keeper or shard of this SDK creates the tables and the
form's record at its first `init`, held or not. An SDK before this
amendment ignores the new tables: it runs
no policy, which is the safe side, and an upgrade back finds the policy
as it was left. The tables are listed in
`conformance/schema/patterns.json` with the other forms. They are the
SDK's, not a cluster format.

**An `aside` range an operator can clear.** A map that changes by
itself must not be left with a range nobody can remove. `Admin` gains a
call, for a held map only, that reopens an `aside` range on the shard
the map names for it, or drops one once `check` shows a complete copy
serving elsewhere (the amendment of 2026-12-16 left removing one "not in
this version"). It is the shard's `aside` route, with the range and
`reopen` or `drop`, refused unless the map is held; `Admin` runs `check`
first and sends it only when the map names that shard for the whole
range (`reopen`) or another shard serves all of it (`drop`). `drop` is
the one deletion outside the protocol that section 9 allows, and it is
the operator's: an `aside` range set aside because both shards took
writes holds the only copy of some of them, so `drop` also takes the
range's row count, as `check` reported it, and is refused if the shard
holds another count.

### A9. Tests, and the cell

- **The model** of stage K2 and K3 (source, target, keeper and directory
  as states), with the policy's decision taken at every step where the
  keeper holds no grant, kills and late answers as before, and a restore
  of each actor to an earlier point: no point `serving` on two shards
  after any step without a restore; with one, the policy stops (`held`
  or `check`) before it starts a change, in every case its check can
  see, and the cases it cannot see are listed.
- **Pure decision**, from `policy-vectors.txt`: each default at its
  edge; split before merge; the gap; `max_shards` and `min_shards`; the
  smaller of a pair moves; a missed reading resets `merge_after`.
- **On a node**: a map of one shard that grows splits by itself and,
  emptied, merges back, with no admin call but `auto`; a single
  oversized key stops it with `one key` instead of splitting forever; a
  held map starts nothing and reads `stopped: held`; a keeper rolled
  back to 0.16 across one alarm and upgraded again resumes its readings
  (the alarm rule of A3); a `start` with a late `begin` is never
  followed by a second automatic change (A3, step 5); `auto(off)` during
  a change lets it finish and starts no other; `cancel` of an automatic
  change stops the policy; an operator's `split` during a reading is
  answered or `busy`, and the wait of A6 is bounded by the deadline; a
  0.16 caller reaches a map with a policy.
- **Cell M7** (section 11's workload, three nodes): a map of one shard
  with the default policy, written at half M1's knee until it holds
  512 MiB, then keys deleted until it holds 64 MiB; the source's node
  killed once inside P3, P5 and P7 of an automatic split. Passes when:
  the map splits and later merges with no admin call; never two changes
  at once nor two automatic ones less than 10 minutes apart; no key
  lost, none doubled, none answered by two shards (M3's checker); the
  kept range answered at 97 % or more during each copy; `auto(off)`
  during a change is followed by no other change; no shard stays above
  twice `split_above` for longer than two changes take. The default
  (off) is reconsidered only after M7 passed on two releases.

### A10. What this amendment does not do

- No trigger by request rate, CPU or latency.
- No several changes at once, and no change of the copy, the fence or
  the window.
- No host read path: the routes of section 7 are as they were.
- It does not make a restore safe by itself (A5).
- It does not shrink a map below the count it had when the policy was
  set, unless `min_shards` says so.

### A11. As built

The Rust SDK runs the policy (`shard/auto.rs`); where the build differs
from A1 to A10, it is here.

- **The API.** `Admin::auto(policy)`, `Admin::auto_off()` (not a
  `Policy::off()`), and `Admin::policy()`, one call to the keeper;
  `Summary::auto` is an `AutoStatus`: the state (`Off`, `On` or
  `Stopped { reason, line, at }`), the policy, when the last reading ran
  and what it found (`idle`, `waiting`, `gap`, `at max`, a split or a
  merge). A keeper before 0.17 has no `policy` route and reads as off.
- **`no size`** also stops a reading, not only `auto`: a shard that stops
  counting its bytes after the policy was set stops the policy at the
  next reading.
- **`drop`** is refused when the shard holds more rows than the count
  sent, not merely another count: a drop resumed after a lost answer
  finds fewer.
- **TypeScript** has the policy, its bounds, its wire and the pure
  decision (`shard-auto.ts`, the same `policy-vectors.txt`), and the
  `Admin` calls; its keeper runs no policy yet: a TypeScript class
  answers `auto` with 404, which `Admin.auto` reports as refused, and
  `policy` with 404, read as off. Go and Python have the `Admin` calls and
  the summary's field.
- **`max_numbers` is a count.** A split decided when the keeper's next
  number is already `max_numbers` stops, `too many shards`, instead of
  taking that number: the keeper never numbers a shard at or past
  `max_numbers`, so a reading never asks more. A merge takes no number
  and goes on.
- **A decision's mark.** `start` carries, after the reopen limit, a
  mark of the reading's decision; the source sends it back after
  `begin`'s ask, and the keeper grants a marked `begin` only while the
  policy is `on` and that decision, from that source, is the one
  pending. A `start` that outlived its reading (the next reading found
  no change row and decided again, or the policy stopped or was turned
  off) is refused at `begin`, and its source drops it. The mark is the
  reading's clock or, if higher, the last mark plus one, kept in the
  policy's row: it never repeats while the clock stands still or goes
  back. Just before `start`, the keeper reads its grant again; it takes
  one event at a time, so no grant lands during the reading, and the
  read only guards that rule. A 0.16 source ignores the mark and sends
  an unmarked `begin`, which skips this check: during a rollout, a late
  automatic merge `start` to a 0.16 source is granted as an operator's
  change (only a merge reaches such a shard: it has no `middle`).
- **More stops.** A grant held past `give_up_after` and 15 minutes
  (`check`, line `grant`, A5); a shard that answers `middle` with 404 or
  501 counts toward `refused`, and `Admin::auto` asks the first shard's
  `middle` before it sets a policy. `init` of a keeper wakes a policy
  left on (A3).
- **The model** (`shard/model_auto.rs`) runs the policy with an interval
  shorter than a step, under kills, lost, late and duplicated calls, and
  sets it again after each stop, as an operator would. It asserts:
  - a reading in every step of a change, on either side (not
    `cancelling`, which only an operator or the reopen limit reaches);
  - a real reading while a source is `asked`, and while it is
    `finishing` after the keeper's end, each deciding nothing;
  - no shard read under a grant;
  - no decision granted twice;
  - the keeper's next number never past `max_numbers`.

  Directed tests run each stop: `reopened` (the change reopened to its
  limit, `cancelling`, every key settled), `not committed` after an
  operator's `cancel` and after a repair's `abandon`, `refused`,
  `rewound`, `one key`, `held`, `no size`, and `refused` from a source
  whose `middle` answers 404 or 501; and a `start` refused at `begin`
  after `auto_off` and after the policy was set again.
- **The restore sweep** takes two histories, an automatic split, and an
  automatic split then a merge back. At four points of each, in flight
  and at the end, it puts each of the source, the target, the keeper and
  the directory back alone to every earlier frame, with no hold and a
  further change due, then runs every alarm. It asserts:
  - no reading starts a change while `check` reports the map unclean;
  - a change a reading starts runs: the source's `begin` is granted for
    that decision (its mark recorded) before the policy is turned off;
  - on a map clean at the restore, one server per point after every
    event, and once the policy is off and every change run out, every
    key served by the shard the map names, with no row outside a range;
  - every unclean case where the policy neither stops nor starts is a
    grant no source drives, stopped later by the `grant` line;
  - a map clean at the restore is stopped only by `beyond`, `rewound`,
    `ungranted` (a source put back to before its `begin`, which the
    keeper answers from its record with an op it ended), or a restored
    automatic change that ends uncommitted.

  A map clean at the restore settles. A target put back behind a source
  past its commit is `lost` at the restore (A5,
  [#786](https://github.com/WasmKeep/wasmkeep/issues/786)); the sweep
  asserts that the cases where `lost` is the only line, which `check`
  read clean before, are exactly the 8 of the split's history where the
  target goes back to before it opened, from the base where the source
  is finishing. A directed case puts the target of a split whose first
  `open` calls were lost back to every earlier frame, from the first
  frame of each step past the commit: a `committed` source copies
  again, a target holding the sealed copy is opened again, and every
  other is `lost`, its source deleting no row in any alarm (TypeScript
  runs the same case from a source `cleaning`). The sweep found a merge's
  target put back to before the split, its source sealed: `stale`. `repair` refuses while
  `check` reports a `lost` or `stale` line: past its commit with the
  keeper or the map put back, it would finish the change
  (`Adopt::Commit`), and the range would then read `none`. When several
  changes over a range are past their commit (a restore brought an older
  one back with its shard), the line names the newest.
- The model is synchronous: A6's crossing of a reading and an operator's
  call is argued there, not run. Not built yet: a two-round model case
  for #686 item 2.
- **#686.** Items 2 (`ForgetAside` only when the map names the source
  for none of the range), 3 (a merge's `holds` compares the target) and
  4 (the `aside` call of A8) are built. Item 1, a source put back by a
  restore that leaves its target a copy of the history the restore took
  back, is built:
  - `page` and `progress` carry the source's round after the fields of
    0.16 (a decoder of 0.16 ignores trailing bytes; one before 0.16
    refuses them). The target keeps the highest round it took a page of
    and answers it, but only to a source that sent a round. It refuses a
    page, and an `open`, of an older round, whatever its sequence.
  - A round is not enough: a source put back inside its round reopens
    into the round numbers of the history it lost. So the source records
    each attempt at a page, its seq and its id, in its row's `last_id`
    (a source used it for nothing), before the flush that precedes the
    page: what the bucket holds of the source covers every page that left
    it. A seq alone is not enough: a page lost before the target, client
    writes, then its retry (the same seq, the rows the writes left)
    applied; a source put back between the two attempts would find the
    target at its mark and go on from its cursor, never sending those
    rows. The grant sets a mark of no page (`seq` 0) in the same
    transaction, so a source put back to before its first page (asked, or
    granted with its first `progress` calls lost) does not take a target
    that holds pages of its round for its own copy. A target whose `have`
    is past the mark, or at it with another page's `last_id`, or whose
    round is past the source's, holds a history the source does not have
    (a lost answer still matches: `progress` returns the id the target
    recorded). A row granted by a source before 0.17 has no mark and
    compares rounds alone, as that version did, until its next page: the
    protection needs both sides on 0.17.
  - The cost: an attempt delivered late (after its retry left) also
    reads as another history, and the source empties the target and
    copies the range again. That costs a copy, never a row, only while
    the target is behind the source. A target ahead of its source (it
    took pages of a history the source's restore took back) holds rows
    the source no longer has, and the reset deletes them: it costs rows
    ([#835](https://github.com/WasmKeep/wasmkeep/issues/835)).
  - Either way, as for a target behind the copy (section 9), the source
    empties the target and copies again. Every reset takes a new round,
    past both the source's and the target's; `reset` carries it after the
    op, and the target keeps it with the emptied range: the last batch
    of `delete_range` and the row's save are one transaction, so it
    refuses a late page of the emptied copy too. A
    `reset` of a round the target already holds empties nothing: a late
    or repeated one would empty the copy that came after it (the random
    schedules found one emptying a sealed copy that then opened). A
    source past its seal stays past it.
  - A cleaning guard that passes ends the backoff a refused one (503)
    started.
  - The model puts each source back from bases where its target holds
    pages of a later round (the sealed copy included), and inside its
    round, and asserts the values each key reads against those the
    restore left. Rust and TypeScript (Go and Python run no shard). A
    directed case loses one attempt at a page, writes, and puts the source
    back between the two attempts: a walk page and a page of `delta` in
    Rust (79 of 1144 cases kept the later attempt with a mark of the seq
    alone), a walk page in TypeScript (8 of 8; its model fences right
    after the walk, so no page of `delta` leaves while clients write).
    Another puts the source back to every frame before its first page,
    its first `progress` calls lost, while the target holds pages of its
    round: 1496 of 2379 cases in Rust and 16 of 16 in TypeScript failed
    without the grant's mark.

  During a rollout, a target of 0.15 refuses a page with the round
  (trailing bytes), and has no `reset` (0.16 added it): the source
  retries until it runs 0.16 or later.
  The policy stays off by default, and the hold comes before any
  restore. `clear_aside`'s `drop` also needs a
  clean `check` and the shard the map names serving every part of the
  range; `reopen` is refused when another shard serves any of it.
- **Not built yet**: A9's node tests and cell M7.

## Amendment of 2026-12-19: a cancel never drops the target's copy

Issue [#830](https://github.com/WasmKeep/wasmkeep/issues/830). No WIT
change, host call, format row, gate or wire change: the plan emits a
step every shard already serves (`aside S lo-hi end N`), before the one
it emitted alone until now.

- **What happened.** The amendment of 2026-12-16 cancels, under the hold,
  a source's change that is `closed`, `sealed` or `copying`, when the
  keeper does not hold it (`ungranted`) or it is `behind`. The cancel's
  drop empties the target's `incoming` copy. When the source was the one
  put back, that copy can hold rows the source sent from the history the
  restore took back: writes acknowledged after the source's restore
  point. They were deleted, and `check` then read clean. Section 9 kept
  an `incoming` range "the only copy left" only when no change brings it;
  a change the repair cancels brings it, so the rule did not apply.
- **The rule, for the cancel arm.** When `repair` cancels a change, it
  never drops a copy that may hold rows newer than what the source serves
  after its restore. When it cancels a change
  whose target holds a copy of that op it has not opened (the target's
  change of the op at `incoming`), it sets the target's range aside
  first, ending that change in the same step, as it does for an
  `incoming` range no change brings. The source's drop then finds the op
  ended at the target and deletes nothing. The copy is kept, listed by
  `check` (an `aside` line, which does not block), and the operator's:
  export it, compare it with what the source serves, rewrite what is
  newer, then `clear_aside`'s `drop`.
- **Why on every such cancel.** The plan reads only `check`'s report.
  The target's round does not tell a source put back inside its round
  (the amendment of 2026-12-18, #686 item 1), and the source's mark of
  its last page is not in `inspect`. Nothing in the report tells a source
  put back from a keeper put back, so a map where only the keeper went
  back, whose source holds everything its target does, gets the aside
  too. That costs the operator a `clear_aside`, never a row.
- **Not for a source already `cancelling`.** It stopped sending before
  its restore point, so every row its target holds was in the source
  when sent, and the source deletes no row of the range: the target's
  copy is never newer than what the source serves.
- **When the map names the target** (a source put back to `copying`, the
  map past the commit), the source's range serves again, the target
  holds an aside copy, and the next round's rule for a range the map
  gives to a shard that holds some of it sets the source's range aside
  too: `check` then reports the range served by none. Neither copy is
  complete (the target's was not sealed, the source's lacks what it
  lost); no rule can choose, and it is the operator's, as
  `docs/deploy/backup-and-restore.md` says.
- **The model.** The Rust sweep of restores now runs more histories with
  `WASMKEEP_SHARD_SEEDS` (N seeds: N / 60 + 1 of each kind, as the
  TypeScript sweep), handles `repair`'s refusal of a `lost` or `stale`
  range (no step ran, no row changed), and checks the row rule both
  sweeps share: a row the repair deletes may go only if, after it, a
  `serving` range holds its key at a strictly higher version. At 420
  seeds it failed before this change (a target's copy of `key5` at
  version 39, the only row of the key, dropped by `adopt 0 1 cancel`)
  and passes after it. Over those 8 histories of each kind, 527 cases
  in Rust and 411 in TypeScript that read clean before now end `none`,
  the case above where the map names the target (checked on the directed
  case `a_cancelled_changes_target_copy_is_set_aside_not_dropped`, from
  that failure; the counts are not broken down further). The larger runs
  take minutes: run them in release (`cargo nextest run --release`), as
  the default nextest timeout ends a debug run.
- **Not changed here.** This amendment covers the cancel arm only. Two
  other paths still empty a target's copy that is ahead of its source,
  and [#835](https://github.com/WasmKeep/wasmkeep/issues/835) tracks
  them:
  - the commit arm: a fenced source put back behind a target that took a
    later round is taken on from its commit, its `open` is refused as not
    sealed, and the guard empties the target;
  - after the hold is lifted: a source put back to `asked` or `copying`
    while the keeper still grants its change reads as a `change`, which
    the repair leaves alone, and the protocol's guard (#686 item 1) then
    empties the target's copy and copies again.

  The amendment below covers both.

## Amendment of 2026-12-19: a copy ahead of its source is set aside, not emptied

Issue [#835](https://github.com/WasmKeep/wasmkeep/issues/835). No WIT
change, host call, format row, gate or wire change: the plan emits steps
every shard already serves (`aside S lo-hi end N`, `adopt S N cancel`,
`adopt S 0 forget`), in two more cases, and the repair's loop plans on a
clean report too.

- **The commit arm.** A fenced source (`closed` or `sealed`) whose
  target's change of the same op is `incoming` at a later round than the
  source's is cancelled, not taken on from its commit, and the target's
  copy is set aside first (the rule of the amendment above). Such a
  source was put back past a reopening: the target took rows of the
  round the source lost, writes acknowledged after the source's restore
  point. Taken on from its commit, the source would ask the target to
  open; the target refuses a copy not sealed in its round, and the
  protocol's guard (#686 item 1) empties a target found ahead of its
  source. A target at the source's round, or an earlier one, is not
  ahead: the arm is unchanged there. A target can also be a round
  ahead with no restore (#850): `reset_target` sends `reset` with the
  new round, the target empties its range and keeps that round, and the
  source saves the round only after the target's answer. A source that
  crashes between the target's answer and its own save comes back at
  the old round, behind its target. The arm then cancels the change and
  sets aside a copy that holds nothing (the target takes the new round
  in the transaction that deletes the old copy's last rows, and refuses
  the old round's pages from then on): no row is lost (the source keeps
  every row of the range, and serves it again once cancelled), and the
  change can be asked again; the operator drops the empty copy with
  `clear_aside`. Telling this
  case apart needs the count of the target's rows in its view, which
  the plan does not read.
- **After the hold is lifted.** A source put back inside its copy while
  the keeper still grants the change reads, in `check`, as a change in
  progress, which does not block. The repair left it alone; once the
  hold was lifted the source found its target's copy ahead of it, and
  the guard emptied that copy. Now:
  - a source `copying`, ungranted or with a target holding an `incoming`
    change of the op, is cancelled under the hold, the copy set aside
    first; one whose target holds nothing of it is left alone (nothing
    there to lose);
  - a source `asked` (no op yet) whose keeper grants it to a target that
    holds an `incoming` change of the grant's op has that copy set aside
    (`aside T lo-hi end N`, N the grant's op), then the ask forgotten
    (`adopt S 0 forget`); the grant, with no source left, is abandoned
    on the next round.
- **On a clean report.** Both cases read clean (a `change` line only), so
  the repair's loop returned before planning. It now plans on a clean
  report too, and applies the plan when it has a step other than
  `raise`; otherwise it returns, as before. The cost is that a map held
  during an ordinary change, with nothing restored, sees that change
  cancelled by `repair` once its target holds a copy, the copy set
  aside and the operator's: a copy and a `clear_aside`, never a row.
  The repair is for a map after a restore; the hold already stops a
  change from moving on. Two other plans of a clean report have a step
  past the counters, and the loop now applies them too (#850): a source
  `asked` (no op yet) that the keeper does not grant is forgotten
  (`adopt S 0 forget`), as a refusal would; and a source `sealed` whose
  target opened the op, the map naming that target, is taken on from
  its commit under the hold (`adopt S N committed V`), as the protocol
  would once the hold is lifted. Neither moves a row. A plan refused on
  a clean report (a shard not held, which does not block) leaves the
  report as it is; any other error of the plan is raised, never read
  as a clean map (#850).
- **`clear_aside` refuses a copy never opened.** A target's copy set
  aside with its change has version 0: it never served, and lacks what
  was never sent to it. `Admin::clear_aside` no longer reopens such a
  range while another shard holds a range over it, in any state; it
  names that shard. When the copy is the only one left, reopening is
  still allowed. Before, it reopened the copy whenever the map named its
  shard and no shard served the range, and once `check` read clean the
  source's fuller copy could be dropped. A reopen raises any range it
  reopens, not only a copy never opened, to the version of the map its
  shard knows, and at least 1 (`max(version, 1, meta)`, #850): once it
  serves, a copy never opened no longer reads as never opened.
- **The model.** Both sweeps of restores run a third kind of history: a
  split with one reopening (its first last page lost, the clock past the
  close budget, then writes to keys of the upper half that only the new
  round carries). A restored world takes its own random stream, derived
  from the history's seed, rather than replaying the history's. The row
  rule now holds after the hold is lifted as well as during the repair.
  Directed cases in both models put the source back to `closed` and the
  target to its copy of round 2; it failed with a write lost before this
  change and ends `none` after it, with the target's rows kept.
  Before this change both sweeps failed at their default seeds with a
  write lost after the lift, and the TypeScript sweep at 420 seeds, with
  the strict row rule, on 27 cases of a source put back to `asked` or
  `copying` with the keeper granting. At 420 seeds (8 histories of each
  of the three kinds), after it, Rust ends
  clean 19,407, lost 530, none 2,266, and TypeScript clean 19,087, lost
  978, none 2,660, with no write lost. The counts are not comparable
  with the amendment above: the third kind adds cases, and a restored
  world's stream changed.
- **Not changed here.** Two paths can still lose a target's newer copy:
  `actor restore` of a shard of a map that is not held (nothing stops
  the change from running on before `repair`), and a source that
  cancelled itself before the hold was set (a `cancelling` source's
  target copy is dropped by the protocol, outside the repair). Both
  need the protocol's guard itself to set a target's copy aside rather
  than empty it, a later change.

## Amendment of 2026-12-22: the host says which incarnation calls

Issues [#835](https://github.com/WasmKeep/wasmkeep/issues/835) and
[#836](https://github.com/WasmKeep/wasmkeep/issues/836); "Not settled",
item 1. An `actor restore` of a shard in the middle of a change leaves its
peer with a copy, and with calls still on their way, that belong to a past
the restored shard does not have. The peer cannot tell: the caller's
address is the same before and after. This amendment has the host say it.
It changes the host only: no WIT change, no host call, no storage format,
no upgrade floor. It adds one capability word and one version of the
restore request. **Section 12 no longer holds as written on that point.**
What a shard does with the caller's is the
[next amendment](#amendment-of-2026-12-22-a-copy-belongs-to-one-incarnation-of-its-source);
an app that ignores the headers sees no change.

### The incarnation

An actor's **incarnation** names one stretch of its history that no
operator restore and no delete cut. It is the text `<scope>.<n>`, such as
`3f9a1c0e5b7d2a44.2`:

- **`n`** is the number of `actor restore`s this life of the actor went
  through, in decimal. Within one scope, a higher `n` is later.
- **`scope`** is 16 lowercase hex digits: the first of the SHA-256 of
  `wasmkeep-incarnation 1\n<app epoch>\n<life>`. The app's epoch is that of
  its files (ADR 0030, section 2), which `deploy --recreate` and a
  whole-app restore renew. Two different scopes have no order.

`life` and the count are two host metadata values of the actor's database,
`life` and `restores`, beside `init_version` and `operator_restore`. A
third, `restore_counted`, is the marker (`operator_restore`) of the last
restore that was counted. They are replicated with it, so they follow a
failover.

- **`life`**, 32 random hex digits, is **drawn by the first write of a new
  life**. That is the record of the first successful `on-init` (the same
  statement writes `init_version` and `life`: a crash leaves both or
  neither), or the replacement an `actor restore` writes over a database
  that names no life. Nothing else draws one: not a redeploy, which records
  `init_version` again, nor a delete, an expiry or a removal, which leave a
  database whose next first write draws.
- **`restores`** is written by `actor restore`, in the reset segment that
  carries its marker: the count of the database it replaces, plus one. The
  life of the database it replaces is kept, if it names one. The marker is
  written a second time as `restore_counted`.
- **Neither is taken from the staged snapshot**: one of an earlier life or
  an earlier count cannot move the value back.
- **An actor that has no life id reads as life `0`**: one whose life began
  before 0.18, or on a node before 0.18. `0` is never raised. The first
  `actor restore` of such an actor draws a life id, as over a deleted one,
  so `0` only ever comes with `n = 0`.

- **A restore that was not counted is found afterwards.** A node before
  0.18 writes the marker and nothing else, so the database it leaves names
  the staged snapshot's life and count, values already given. The first
  node of 0.18 to run the actor sees `operator_restore` differ from
  `restore_counted`. It then draws a new life, sets the count to 0 and
  records the marker, in one statement, uploaded before any guest code runs.
  Not one more on the count: the snapshot may be from before a delete or
  from before a counted restore, so that value may have been given too. An
  actor restored before the upgrade is found the same way, once. The first
  `on-init` after a delete records the marker the delete carried over, so
  it is not found again. An actor never restored has no marker: nothing is
  written for it.

So the value **changes** on every `actor restore`, on a new life after any
delete, and on a whole-app restore. It **does not change** on a failover, a
move, an eviction, a restart, an upgrade or a deploy. No value is given to
two stretches of history, with one exception, below.

Until the first `on-init` is recorded the actor has no incarnation. An
actor opened and never written still writes nothing, so what "ended" means
in ADR 0054 does not change. A node reads the value once when it opens the
database, and again after a restore or a delete, never per call.

### The two headers

On a call whose caller is an actor (`actors.call`, `calls.call-many`):

| Header | Value | Set by |
|---|---|---|
| `x-wasmkeep-caller-incarnation` | the calling actor's incarnation | the node that runs the caller, beside `x-wasmkeep-caller`; signed with it between nodes |
| `x-wasmkeep-incarnation` | the called actor's own incarnation | the node that runs the callee, at delivery; never sent between nodes |

A guest can set neither, and a client's are removed: both names are in the
host's `x-wasmkeep-` range (ADR 0023). A request from outside and a call
from the app's front carry neither.

**A missing header means "not known", never life `0`.** It is missing when
a node before 0.18 runs the caller or the callee, on a call made from inside
the caller's first `on-init`, and on one made in the same event after
`delete-self-durable`. A callee must take such a call as it did before.

Between nodes, the caller's header is a line of the hop's signature, so a
node before 0.18 would not verify a hop that carries it. It goes only to a
node that announces the word `incarnations`, as `x-wasmkeep-placed` goes
only to one that announces `place`; to any other the call is, byte for
byte, what it was.

### The gate, and version 2 of the request

A node before 0.18 that carried out an `actor restore` would not count it.
Two things make that rare:

- **`actor restore` waits until every node of the app announces
  `incarnations`**, live or not, as it does for `actor-restore` and
  `blobs`. The command refuses, naming the node; a request already written
  stays pending at an owner of 0.18.
- **The request's header is `wasmkeep-restore 2`**, with the fields of
  version 1. A node before 0.18 reads version 1 only: as the owner it
  refuses the request, deletes it and replaces nothing. This covers a
  heartbeat out of date. A node of 0.18 carries out both versions, and
  counts both.

**They do not prevent it.** A command before 0.18 knows neither the word nor
the version: asked of an actor whose owner is before 0.18 too, the restore is
done and not counted. `restore_counted` is what covers it, once a node of
0.18 runs the actor. Until then the actor is on a node that sends no
incarnation, so its calls say nothing, as every call of that node.

**The gate also waits for the other nodes' views, and for the calls they
sent.** A node leaves the caller's header out of a call to a peer it last
saw without the word. After the peer is upgraded, that view lasts at most
the heartbeat horizon (three periods and the tolerated clock skew) by the
sender's own clock: past it, a node no longer believes such a heartbeat, and
refuses the call rather than send it without the header. A call sent just
before can still wait at its callee as long as its sender waits for an
answer (`FORWARD_TIMEOUT`, 30 s): then the sender closes the connection, and
a queued event whose sender has left is not run. So the owner carries a
restore out only once it has itself seen every node announce the word for
the horizon, one more skew and that time: 41 seconds with the defaults. What
it saw is in memory: a restore asked just after the owner started waits as
long. The command says so while it waits. One case is left: a sender whose
machine disappears without closing its connections leaves its call in the
callee's queue. If the callee takes longer than this wait to reach it, it
runs, and is read as an older node's.

A whole-app restore has no such gate: it renews the epoch.

### Mixed versions

While a cluster runs 0.17 and 0.18, calls to and from its older nodes carry
no incarnation, and nothing can be concluded from them. A node before 0.18
keeps `life` and `restores` in the databases it holds, and drops them with
a delete, as any node does.

The exception to "never twice": every life begun on a node before 0.18
reads as life `0`, so two such lives of one actor, one deleted before the
other began, share `<scope of 0>.0`. They are not told apart, as before
this amendment. No value of life `0` with `n` above 0 exists, so no such
life can be taken for an older one and refused. The next `actor restore`, or
the next life on a node of 0.18, ends it.

A first `on-init` whose commit is lost with its node before the bucket has
it is run again elsewhere and draws another id. A peer that was called in
between sees another scope, and nothing of that first life is left to
confuse with it.

### What a shard may conclude

For the amendment that will use them, and for an app that reads them:

- same scope, lower `n` than one already heard: a call sent before a
  restore of the caller. It can be refused.
- same scope, higher `n`: the caller was restored since.
- **another scope: the two cannot be ordered**, and the safe reading is
  that the caller is newer. For a target holding a copy, that means keeping
  it: a kept copy takes no page and no reset, and a cleanup deletes none of
  its rows. The first restore of an actor from before 0.18 is such a case:
  its late calls are not recognized as old, which can cost a copy kept for
  `check` and `repair`, never a row. Raising `0` instead would have kept
  the order for that one restore, and repeated a value across two lives,
  which can cost rows.

### Tests

`crates/wasmkeep-server/tests/cluster/incarnations.rs`: both headers here
and across a hop; the value across an eviction, a restart, a redeploy and a
failover; one more per restore whatever the staged snapshot holds; a
failover before and after the reset of a restore; every kind of delete; a
removal; restores over a delete with no event between; restores nothing
counted, from snapshots of before and after a counted one; an actor from
before 0.18; another epoch; no value before `on-init` is recorded; the gate
and its wait. The
wire tests hold the bytes of a hop with the header and without it, and
`scripts/mixed-version.sh` runs the gate, the refusal of version 2 and a
restore nobody counts with a real older node.

## Amendment of 2026-12-22: a copy belongs to one incarnation of its source

Issues [#835](https://github.com/WasmKeep/wasmkeep/issues/835) and
[#836](https://github.com/WasmKeep/wasmkeep/issues/836); "Not settled",
item 1. A source put back by `actor restore` in the middle of a change, with
no hold, found its target's copy ahead of it, emptied it, and copied again.
The copy could hold the only rows with the writes the restore took back. The
same happened with a page or a cleanup that left the source before the
restore. From 0.18 the target tells the restored source from the one that
filled its copy, by the caller's incarnation, and keeps what it holds. It
changes the SDK: no WIT change, no host call. The Rust SDK has it with this
amendment; the bytes and texts are pinned in
`crates/wasmkeep-sdk/src/shard/incarnation-vectors.txt` for the TypeScript
one.

This replaces the last paragraph of section 9 where the source was put back:
the guard still empties a target that was put back, and no longer one that
holds a copy of another incarnation of its source.

### What the target does

- **It records two incarnations of its source with its copy**: `began`, the
  one that sent page 1, and `heard`, the latest that called. A copy from
  before 0.18 takes the first it hears for both. They are in the `request`
  column of the target's change row, which only a source used: a tag, a
  version, two flags, the two texts and a token. A target of 0.17 left the
  column empty and leaves it as it finds it.
- **An older incarnation is refused**, `409 stale: ...`: same scope, lower
  count. The call left before a restore. Obeyed, a late `drop` could take the
  copy that a later incarnation had filled and sealed.
- **Any other new one is recorded**, and in the bucket before the answer:
  same scope and a higher count, or another scope, which has no order. The
  copy is then **kept**.
- **A kept copy takes no page and no plain `reset`** (`409 kept`), and a
  `drop` is answered done and deletes nothing. `progress` and `open` are
  answered as before: a kept copy sealed in the source's round is complete,
  and opens.
- **A call with no incarnation** is taken as before 0.18. It records
  nothing, raises nothing and is refused nothing.
- **A cleanup that has deleted a row takes the copy's seal**, in the same
  transaction, and the copy takes no page until the cleanup has ended
  (`409 emptying`). Its source then has the rest emptied and copies again.
  Half a cleanup can no longer be taken for a complete copy.

**An opened range is never kept.** It is no longer a copy: the target serves
it, and clients write there. Were it kept, its source, put back to before its
seal, would serve the range as well, with nothing to end one of the two. The
two servers that such a restore already makes are `check`'s and `repair`'s, as
before. Nothing is deleted at the target, which refuses `drop` and `reset` of
an open range. What can be lost is what the *restored source* takes meanwhile, a
second server the map does not name. `repair` sets its range aside if it
forgets the change, and those writes are then the operator's to export. If the
change instead goes on from its commit, the source's cleaning deletes them with
the rest of the range. A source that has given the change up can also stay
beside its open target ([#919](https://github.com/WasmKeep/wasmkeep/issues/919)).
The [next amendment](#amendment-of-2026-12-22-a-row-is-deleted-only-first-hand)
ends both.

### What the source does

- **Before its seal** it holds every row it serves, so it cancels the change.
  Its outcome is `cancelled: kept`. The copy stays at the target for `check`.
- **Past its seal** it never serves the range again, and it still holds every
  row it ever sent: it has nothing to learn from the copy. If the target asks
  for the copy again, the source sends `reset`; the refusal of a kept copy
  carries a **token**, and the source sends `reset` once more with it. The
  target empties the copy only for its own latest token. It draws another
  each time it hears of another incarnation, so a `reset` sent before that is
  refused. A page refused as kept leads there too. Without this, two shards put
  back into the same change waited for each other for ever, and so did a source
  put back while it sent its copy again.
- **Under the hold** a source says so in its `reset` and `drop`, and a held
  target refuses one that does not, `503 held: ...`. Only a source that
  `repair` steps speaks under the hold; any other such call left before it.

### What is still lost, and when

Three calls are obeyed that should not be, all with **no hold**. Each deletes
rows of the target's copy. (The next amendment ends the third.)

1. **A `drop` or a `reset` that left the source before its restore** and runs at
   the target after it, before the target has heard the restored source on this
   change. Nothing the target knows tells it from the same call a moment
   earlier, and a second confirmation would travel the same way. The rows it
   deletes are those that call would have deleted just before the restore: the
   source held them then, and the restore took them from it. The target hears a
   source only through the calls of the change they share. If the restored
   source has no such change, or does not run, this stays open until `repair`
   ends the copy.
2. **The same `reset` with the copy's token**, its source put back between
   sending it and its arrival. The same rows, for the same reason.
3. **A `reset` from before a restore of the *target***
   ([#922](https://github.com/WasmKeep/wasmkeep/issues/922)). It takes a target
   put back twice, the second time after its source had deleted its rows. The
   range is then already `lost` to the live map, and the `reset` empties what
   the target had left. The rows are in the target's history.

Under the hold a target refuses all three, since they do not say that their
source is held. So the rule for the operator is one line: **restore a shard
under the hold**, and before any `repair`. After a step of `repair`, a call can
say that its source is held and still outlive a restore: `repair` can return
with a move running, and a call it gave up on can arrive later. That a call was
made under a hold does not say which one, so a new hold does not close this. To
restore again after a `repair`: stay held, wait until `check` lists no `change`,
then 30 s more. That is the longest a call can wait before it starts at the
shard it was sent to.

A page counted short (#920), a page put on another copy (#932) and an end read
as an opening (#930) lose writes here as in 0.17. The next amendment ends them.

### Two copies, neither complete

When both shards are put back into a change that had ended, the map names the
target. 0.17 copied again and recovered by itself; that is also how it lost
the target's later rows. From 0.18 the source gives the change up, the range
is served by no shard, and an operator chooses. **This trades availability for
rows, on purpose.** The end is `repair`'s `none` with both copies `aside`, as
it already was for the same two restores under the hold (amendment of
2026-12-19).

That end had no way out but a restore of the map: `clear_aside` refused to
reopen the target's copy, which was never opened, and the source's range,
which the map does not name. Now:

- `clear_aside` reopens the source's range when every other copy of it was
  never opened. It is complete, as of the source's restore point.
- It then drops the target's copy, though the map names the target, because
  another shard serves all of the range.
- `repair` moves the range to the target by the protocol, since the map gives
  it to that shard.

The other choice is to put the target back to a point after it opened the
range, if its history has one. The target's copy can still not be served
beside the source's, nor the source's rows dropped while no shard serves them.

`Admin::advice` writes this out for a report: the range, each copy's rows, the
highest version in each, and the calls with their arguments
(`advice-vectors.txt`). A higher version at the target means later writes; the
same or a lower one proves nothing, since a restored source gives versions
again. It also says to run `check` once more after the hold is lifted: a
source put back to its closed window beside a target of the same round reads
as a change in progress until they speak.

Ending without an operator when the two copies are equal was not built. The
target's copy was never sealed, so equal rows would have to be proven by
reading and hashing both ranges, for a case where the last page was all that
was missing.

### A whole-app restore

It renews the epoch, so every actor has a new scope and every copy in
progress is kept at its source's next call. Each actor comes back at the
moment it was read. A backup reads several actors at once, about in the order
of their names, class by class. The names are the app's, so any order between
the two shards, the keeper and the directory is possible.

- **Held, checked and repaired, as the guide says, it ends exactly as with
  0.17**, whatever the order.
- **With no hold**, a change that was before its seal when its source was read,
  and over when the map was read, now needs the operator. That takes a change
  that ends within one run, between those two reads: unlikely, not excluded.

### Versions side by side

- A target of 0.17 ignores the token and the mark, and obeys a `reset` or a
  `drop` as it does today (run against 0.17.5, Rust and TypeScript). Its copy
  has the protection of 0.17.
- A source of 0.17 takes `kept`, `stale` and `held` for a call that failed,
  and asks again.
- **A held source of 0.17 and a held target of 0.18 do not finish a repair
  that needs a cleanup**: the source cannot say that it is held. `repair` then
  ends with an error, and `check`'s advice says the same: which shards run
  which side of 0.18, and to finish the deployment. The shards of a map run
  one component, so this lasts as long as a rollout.
- **The `kept` line of `check`** is Rust's, and TypeScript's once it has these
  rules. The `check` of Go, Python and C reads the same shards and calls it a
  change in progress.
- An SDK rolled back to 0.17 keeps what the column holds and applies none of
  these rules.

### Tests

The model has the restores of a source, of its target and of both, any number
of each, with new scopes among them, in splits, merges and splits that
reopened. Clients write and delete, operators cancel, actors die, and calls
are lost, late or repeated, under the default settings and shorter ones. After
every event, **no value that a client was told is written may have left its
last shard**, unless a restore took it or a client wrote or deleted over it.
With thousands of histories it finds #920 and #922 by itself.

The schedules that lost rows in 0.17 are cases of their own, with those that did
not and must not start to. The random schedules with no restore assert that no
copy is kept and no call refused as old. Pairs of restores that end with the
operator are walked to their end both ways: the range is served, and a write
there is still there after a kill.
`crates/wasmkeep-server/tests/cluster/shard_restored.rs` does it once on real
nodes, with real `actor restore`s.

**Five tests changed their end.** They put a source back with no hold and
expected it to copy again and finish. They now expect the copy to be kept, with
every row, `check` to name it, and a held repair to end it:
`restores_of_each_actor_stop_the_policy_or_start_nothing`,
`an_older_source_round_leaves_a_newer_copy_to_a_repair`,
`a_source_put_back_inside_its_round_leaves_a_newer_copy_to_a_repair`,
`a_source_put_back_between_two_attempts_of_a_page_leaves_the_copy_to_a_repair`
and `a_source_put_back_before_its_first_page_leaves_the_copy_to_a_repair`.

## Amendment of 2026-12-22: a row is deleted only first-hand

Issues [#919](https://github.com/WasmKeep/wasmkeep/issues/919),
[#920](https://github.com/WasmKeep/wasmkeep/issues/920),
[#922](https://github.com/WasmKeep/wasmkeep/issues/922),
[#930](https://github.com/WasmKeep/wasmkeep/issues/930),
[#932](https://github.com/WasmKeep/wasmkeep/issues/932) and
[#943](https://github.com/WasmKeep/wasmkeep/issues/943). Each lost rows because a
shard deleted on something it had been *told*: "that change has ended", "I hold
page 7", "I serve that range". A restore can make any such statement true of
another history. So the statements go, instead of getting one more condition.

This is the Rust SDK of 0.18, with every node at 0.18. The tables gain columns;
the prefix of the wire stays `v1`.

### The rules

1. **`clean` deletes a batch only on `200` to its own `open`.** That `open` now
   names the copy: the change, its range, its round and the id of its last page. A
   target answers `200` only for its own row of that change, opened from that very
   copy. **Every other answer deletes nothing.** If the answer is "ended", or
   "opened from another copy", the source sets the rows it still holds `aside`,
   ends the change, and its outcome says so. Any other answer is asked again.
2. **A copy changes only between the two incarnations that began it.** The
   amendment above says it of the source. The target now stores its own incarnation
   with the copy too, and compares it at each call. If it changed, the target was
   put back: it takes no page, and answers with a round *later* than the source's,
   which every source since 0.17 takes for a copy to start again. A `reset` names
   the copy it empties by a token, and one that names another is refused.
3. **Each page names the page before it**, by its 16-byte id. The target refuses a
   page that does not follow its last one. The source counts an answered page by
   its number, no longer by adding one.
4. **The map alone decides who serves.** A source whose target opened the range, or
   ended the change, before the source had seen its own seal was put back. It has
   the keeper `commit` again (idempotent, and done again in a map put back too),
   then asks **`named`**: which shards does the map name for this range now? If
   others, it sets its own rows `aside`. If itself, it goes on serving. It never
   asks a shard whether *it* serves. So two shards never give way to each other.
5. **A range never serves again beside another shard that serves it**, in a
   `repair` as well as after a failed commit.

A keeper before 0.18 does not know `named`: the source then goes on as in 0.17.

### What `repair` does otherwise

- It no longer moves an old copy to the shard the map names while a fenced source
  still brings that shard the same range. The old copy goes aside, and the change
  brings the newer rows (#943).
- A source that had begun to clean, towards a target that holds nothing of the
  change, sets what it has left aside. Before, it was taken over and asked for ever.
- Before a closed range serves again, the rows of any other shard that serves it go
  aside, or its own do, as the map says. Before, both served it for one call, under
  the hold, where neither answers a key.
- Two copies whose changes have no source no longer wait for each other.
- A change between two shards of which the map now names neither is cancelled.

### What `check` and `advice` say

- **`blocked S OP`**: a change brings shard `S` a range over which it keeps rows
  aside. The change waits until they are cleared. The line blocks.
- **`stale` in two more cases** where the target was put back to when it served the
  range itself, and the change can never end: the source is back at `closed` to send its
  copy again, or has cleaned and holds no range any more. Both read as a change in
  progress before.
- **`Admin::advice` gives the facts, then one instruction**, and names a call only if
  it would be accepted at that moment. A test follows it to the letter from every
  moment of the random histories, to a clean map that answers right.
- `clear_aside` also reopens a range that no other shard has any copy of, though the
  map names another shard.

### Two waits that never ended

- The keeper answered a repeated `commit` from its own record. If the directory was
  put back in between, the target served what the map gave to the source: `check` was
  clean under the hold, and the range had no server after it. The keeper now looks at
  the map, and makes the change there again.
- Two shards, each put back into a change towards the other, each waited for the
  other's end. A shard whose only change is its own now answers a `drop` as done: it
  holds nothing of that change.

### What this does not promise

**No known schedule deletes the only copy of a row.** That is not a promise that a
restore without the hold is safe:

- **Two shards can still serve one range** after a shard is put back to before a
  change that ended long ago. No change runs, so no rule here is asked. `check` says
  `two`. A shard learns its own incarnation only from a call of another actor
  ([#940](https://github.com/WasmKeep/wasmkeep/issues/940)).
- **Rows kept are not rows served.** Rows set aside can hold the last value of a key
  while the map answers an older one, until an operator compares. In the random
  histories with no hold, 0.1 to 7 % ended so, by who was put back, and 3 to 14 %
  answered a deleted key.
- One batch of the source's cleaning can fall between the target's `200` and a restore
  of that target. Those rows are in the target's history.
- With no hold, two calls from before a restore of the **source** are still obeyed: the
  first two of [the list above](#what-is-still-lost-and-when).

### A shard or an SDK before 0.18

A target of 0.17, Rust or TypeScript, ignores the new fields of a page, an `open` and a
`reset`. A source of 0.17 names no page and no token, and is obeyed as before. So one
side at 0.17 leaves the losses above possible. The other SDKs have none of this yet
([#929](https://github.com/WasmKeep/wasmkeep/issues/929)); what a port has to pass is
`repair-018-vectors.txt`, `incarnation-vectors.txt`, `kept-vectors.txt` and
`advice-vectors.txt`.

### Tests

In the Rust model, with random histories of restores, deaths, late and repeated calls,
writes and deletes; the numbers run are in the pull request.

- **No restore costs a row.** A value may leave its last shard only if a restore took it
  or a client wrote over it: with no hold and one to four restores of either side, in a
  split, a merge back, and a split to a third shard.
- **What is answered** is counted beside it: with no hold, a key can be answered with
  something else than its last value while that value is on another shard.
- **Several actors under one hold**, from every durable step of a change: one at a time,
  all before one `repair`, and on to the next although `check` was not clean. No row is
  lost, and every key is served after the lift.
- **The advice, followed to the letter**, ends in a clean map that answers right.
- **Each rule taken out fails a test.** So does the guard of #835 in `repair`, beside a
  row rule that now knows which rows a client deleted.
- On real nodes, with real `actor restore`s: a source beside its open target, and two
  shards put back into an ended split.
