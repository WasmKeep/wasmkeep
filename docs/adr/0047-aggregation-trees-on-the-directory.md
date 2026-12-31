# 0047. Aggregation trees on the shared directory

- Status: proposed, preview in 0.11 (2026-11-30). **Not measured on three VPS.**
  Its `v1` wire is settled in 0.16
  ([amendment of 2026-12-14](#amendment-of-2026-12-14-the-v1-wire-is-settled)).
  An add pulls a leaf's flush in from 0.16
  ([amendment of 2026-12-17](#amendment-of-2026-12-17-an-add-pulls-the-flush-in)).
  A tree always makes progress from 0.16.1: a batch holds at most 128
  series, taken in turn, and a child sends one new batch per call
  ([second amendment of 2026-12-17](#second-amendment-of-2026-12-17-a-tree-always-makes-progress)).
- Milestone: `0.11.0`, "Aggregation trees on the shared directory", as a
  preview until the workload of [section 9](#9-the-workload-and-its-targets)
  is run.
- Follows: [ADR 0040](0040-directory-broadcast-groups-and-the-reconnecting-room.md)
  (the directory, section 2, and its open question 5),
  [ADR 0025](0025-calling-several-actors-at-once.md) (`reentrant`, and
  two chains that wait on each other),
  [ADR 0034](0034-batched-plain-writes.md) (batched plain writes, their
  loss bound, `storage.flush`),
  [ADR 0009](0009-alarms-in-a-cluster.md) (the alarm index) and
  [ADR 0015](0015-kv-and-queues-as-sdk-patterns.md) (a pattern is SDK
  code an app's own class runs).
- Amends: nothing. **No WIT change, no host call, no host change, no
  format row, no gate** ([section 11](#11-no-wit-change-and-no-host-call)).

## Context

A counter that many callers add to is one actor, and one actor runs one
event at a time. [Designing for hot actors](../build/hot-actors.md)
says to split independent state, but a total is not independent state:
every add wants the same row. The usual answer is a tree. Many leaves
each take a share of the adds, keep a small sum, and pass it up now and
then; the root holds the total, a little late.

ADR 0040 built the directory for this ("the broadcast group is its
first user, sharding and aggregation are to reuse it"). What the
platform gives, and what this record must work within:

- A chain of calls must not come back. An actor waiting in a chain is
  `reentrant`; two chains waiting on each other end in `timeout`
  (ADR 0025).
- An alarm is the only timer, and an actor has one. Changing it is a
  write, and in a cluster an index PUT; in a batched class the PUT is
  made once per segment, before the segment's own, and the entry it
  replaces is deleted after the acknowledgement (ADR 0034, section 9).
- A plain write of a batched class can be lost with its node, and what
  later events sent to other actors may already rest on it: "another
  actor can make durable what this one loses", "counters and ids can be
  handed out again" (ADR 0034, section 12).
- `storage.flush` returns once every write committed before it is in
  the bucket; `exec-durable` is `exec` then `flush`. Its `internal`
  starting `not durable: still uploading` means the wait ran out, not
  that anything failed (ADR 0034, section 4).
- A callee sees `x-wasmkeep-caller`, set by the host and removed from
  outside requests (`actor.wit`, `actors.call`).
- A front has no memory between requests, so it cannot keep a lookup
  (ADR 0040, open question 5).
- A durable write on three VPS (one node per OVH VPS-2, 4 vCPU, 8 GB) takes 54 to 79 ms at p50 and
  0.4 to 1 s at p99 ([benchmarks](../about/benchmarks.md#three-nodes-against-a-real-bucket)).

## Decision

One SDK module, in Rust (`wasmkeep_sdk::aggregate`) and TypeScript
(`aggregate` in `@wasmkeep/sdk`). The app deploys the module's node
under two class names, a **leaf** class and a **sum** class, both
`internal`, beside the **directory** class it may already have. The
front, or any actor of the app, uses one client: `add`, `read`.

```text
callers ──add──▶ leaf ──apply (on its alarm)──▶ [middle] ──apply (on its alarm)──▶ root ◀──read── callers
                                                                                    │
                                              directory ◀──create, split (on its alarm)
```

### 1. What a tree holds

A tree has a name (1 to 48 bytes of `a-z`, `0-9`, `_`, `-`). It sums
**series**. A series is a name (1 to 128 bytes of UTF-8, no control
character) with two numbers: `count`, the adds it received, and `sum`,
the signed 64-bit total of their amounts. An amount may be negative.
Both saturate at their bounds; `stats` counts each time one did.
Saturation happens at each merge. Signed saturation is not associative:
near the bounds, grouping and arrival order can change the final sum.
Exact-sum claims below require that no merge saturates.

Nothing else is aggregated in this version: no minimum, no maximum, no
sketch, no window. A window is the app's: it names the series
`views:2026-11-30T10`.

Three roles, one handler. The role is read from the actor's own
address (`actors.self-address`):

| Role | Address | Parent |
|---|---|---|
| leaf `n` | `<leaf class>/<tree>.<n>` | the root when `n < 64`; otherwise the middle `<tree>.m<n / 64>` |
| middle `j` (`j >= 1`) | `<sum class>/<tree>.m<j>` | the root |
| root | `<sum class>/<tree>` | none |

`64` is this version's fan-in and is not an option: a child's parent is
then a function of its own name, for its whole life. The first 64
leaves report to the root; every further 64 share a middle. A tree has
at most 4,096 leaves (the directory's entry limit), so the root has at
most 127 children.

A leaf exists from its first event *(inferred: an actor's `on-init`
runs with the first event sent to its address)*. Nobody creates it and
nobody tells it its parent.

### 2. Calls go upward only

Order the actors: caller, leaf, middle, root, directory. **Every call
goes from an actor to one later in that order, and never back.**

| Who | Calls | In which event |
|---|---|---|
| a front, or an app's actor | a leaf (`add`); the root (`read`, `list`, `stats`, `setup`); the directory (`lookup`, `entries`) | its own |
| a leaf | its parent (`apply`) | `on-alarm` only |
| a middle | the root (`apply`) | `on-alarm` only |
| the root | the directory (`create`, `entries`, `split`) | `on-alarm` only |
| the directory | nobody (ADR 0040) | |

**No handler of a request makes a call.** `add`, `apply`, `read`,
`list`, `stats` and `setup` read and write the actor's own database and
answer. A call is made only from `on-alarm`, one at a time
(`actors.call`, never `call-many`), to an actor whose handler calls
nobody.

So ADR 0025's two failures cannot be reached:

- `reentrant` needs a call into an actor already waiting in the chain.
  A chain here has one caller and one callee, and the callee calls
  nobody *(inferred: an alarm's event starts a chain of its own)*.
- Two chains waiting on each other need two actors that each call the
  other, or a callee that calls. A parent never calls a child, and the
  order above has no cycle.

What the rule forbids, and this version therefore does not have:

- **A fresh read.** The root cannot ask the leaves what they hold. A
  read is the root's own rows, as late as section 7 says.
- **A drain or a merge driven from above.** The root cannot tell a leaf
  to stop, to flush or to hand over. A tree grows; it does not shrink
  (section 6).
- **A parent told to a leaf.** Hence the names of section 1.

An app must not add a call to these classes' handlers. Its own actors
may call `add` and `read` from any event; their chain ends at the leaf
or the root.

### 3. A delta is applied exactly once

**State**, in each node's SQLite (tables prefixed
`wasmkeep_aggregate_`):

```sql
CREATE TABLE pending  (series TEXT PRIMARY KEY, count INTEGER NOT NULL, sum INTEGER NOT NULL); -- leaf, middle
CREATE TABLE outbox   (seq INTEGER PRIMARY KEY, body BLOB NOT NULL);                         -- leaf, middle
CREATE TABLE children (child TEXT PRIMARY KEY,                                               -- middle, root
                       have INTEGER NOT NULL, durable INTEGER NOT NULL);
CREATE TABLE totals   (series TEXT PRIMARY KEY, count INTEGER NOT NULL, sum INTEGER NOT NULL); -- root
-- plus one meta row: next_seq, the confirm wait, the shape (root), counters for stats
```

**Sealing.** A child turns its `pending` rows into a **batch**: one
transaction inserts `outbox(seq = next_seq, body)`, deletes the rows it
took and adds one to `next_seq`, and **commits with `exec-durable`**.
The body is the series in byte order with their two numbers, framed
with the SDK's `wire` module. A batch holds at most 1,024 series (a
0.16.1 node seals at most 128, [second amendment of 2026-12-17](#second-amendment-of-2026-12-17-a-tree-always-makes-progress)) and is
never changed once sealed: a batch sent twice is the same bytes.

**A batch is sent only after a durable point of the same event
answered `ok`.** The child never calls its parent on a seal the bucket
does not hold.

**The idempotence key is `(child, seq)`**, where `child` is the
`x-wasmkeep-caller` the host set, not a field of the body, and `seq` is
the child's own counter from 1. The parent keeps one row per child.

**`apply(batches)`**, a request from a child carrying its whole outbox
in `seq` order (at most 4 batches). The parent, in one transaction with
a plain commit:

1. refuses a caller that is not a leaf or a middle of this tree, by
   class and name (`403`);
2. reads `have` for the caller (0 without a row);
3. for each batch: `seq <= have` is skipped; `seq = have + 1` is added
   to `pending` (a middle) or `totals` (the root), and `have` becomes
   `seq`; a larger `seq` is a gap (below);
4. writes the row, and sets its alarm to `now + flush_every` if none is
   pending;
5. answers `(have, durable)`.

The sums and `have` are in one transaction, so a parent that loses the
commit loses both together.

**`durable`** is the highest `seq` of that child the parent knows to be
in the bucket. The parent learns it only one way: in its `on-alarm`,
after its own durable point answered `ok` (its seal's `exec-durable`,
or `storage.flush` when it has nothing to seal, which is always the
root's case), it runs `UPDATE children SET durable = have WHERE durable
< have`. No event runs between the durable point and that statement, so
every batch counted in `durable` was committed before the flush. The
statement is a plain write: losing it only makes `durable` smaller.

**The child deletes a batch only when `seq <= durable`.** Until then it
sends the batch again with every `apply`. This is the room and the edge
of ADR 0040 turned around: the answer says what the receiver has, and
the sender resends from there.

**The two crashes.**

- *The child's node dies after the parent applied `seq = s`.* The seal
  of `s` was in the bucket before the call, with `next_seq = s + 1` in
  the same commit. The restored child still has batch `s` in its
  outbox, the same bytes, and sends it; the parent skips it. It can
  never seal other adds as `s`. Without the durable seal it would:
  the restored child would number a different batch `s`, the parent
  would drop it as a repeat, and the adds restored in `pending`, already
  counted above in the first `s`, would be counted or lost by chance.
  What the child does lose is plain: deletes of confirmed batches (they
  come back and are skipped again) and adds not yet sealed (section 5).
- *The parent's node dies after it answered.* If the parent is batched,
  its commit may be lost: `have` goes back to some `h`, and the sums
  with it. `h` is at least the `durable` it ever answered, because that
  figure only counted commits a flush had covered. The child kept every
  batch above `durable`, so its next `apply` carries `h + 1` onward and
  the parent applies them once more, to sums that no longer hold them.
  A middle's own sealed batches are safe the same way: a seal is
  durable, and a flush covers every commit before it, so a sealed batch
  never contains an apply the middle could lose.

So at every durable state, a parent holds an exact prefix of each
child's batches, each once.

**A gap** (`seq > have + 1`) cannot follow from a failover, by the
above. It can follow from a restore of the app to an earlier point
which puts actors back to different moments. The parent
then applies the batch, sets `have`, and counts the gap and the batches
missed in `stats`: a tree that is restored keeps running and says by
how much it is off. The opposite case, a child restored behind its
parent, repeated numbers that the parent skips, until 0.19.3
([amendment of 2026-12-26](#amendment-of-2026-12-26-a-node-that-was-put-back)).

**Not chosen: the parent applies with `exec-durable` and the child
deletes on `ok`.** Simpler, and exact. But the parent then runs one
apply per bucket round trip, about 18 a second next to the bucket and
1 to 2.5 a second at the three VPS’ p99, against up to 127 children each
calling once per `flush_every`; and every leaf's flush would wait for
two durable writes instead of one. The `durable` column buys a parent
that applies at the speed of a plain write.

### 4. What a flush costs

**One alarm, three uses.** A node sets its alarm:

- to `now + flush_every` when an `add` or an `apply` finds none pending
  (`alarms.get-alarm` is none), or one later than that: an event pulls a
  later alarm in to the flush interval and never pushes an earlier one
  out ([amendment of 2026-12-17](#amendment-of-2026-12-17-an-add-pulls-the-flush-in));
- to `now + confirm wait` at the end of an `on-alarm` that leaves
  batches unconfirmed and nothing pending (the wait starts at twice
  `flush_every` and doubles to 60 s);
- to now, at the root, while its shape is not complete (section 6).

A node with nothing pending, nothing unconfirmed and a complete shape
has no alarm. An idle tree costs no request.

`flush_every` is 2 s by default (200 ms to 60 s), per class.

**`on-alarm`**, the same steps for every role:

1. **The durable point.** With a parent, rows in `pending` and fewer
   than 4 batches in the outbox: seal (section 3). Otherwise
   `storage.flush`. On `not durable: still uploading`, set the alarm to
   `now + 50 ms` and return `ok`: nothing is sent. On any other
   `internal`, return the error (replication stopped; the host retries
   the alarm, 1 s doubling to 5 min, ADR 0009).
2. `UPDATE children SET durable = have ...` (a middle, the root).
3. The root: one step of its shape, if any is left (section 6).
4. With a parent and a non-empty outbox: one `apply` (from 0.16.1, one
   call per new batch, [second amendment of 2026-12-17](#second-amendment-of-2026-12-17-a-tree-always-makes-progress)). On `200`, delete
   the batches at or below `durable`. On a failure, a `timeout` or a
   `503`, nothing.
5. Set the next alarm by the rules above: now if a seal left rows
   behind (more than 1,024 series), `now + flush_every` if `pending` is
   not empty or the send failed, the confirm wait if only unconfirmed
   batches are left, none otherwise.

The handler returns `ok` in every case but a stopped replica, so its
waits are its own and not the host's retry schedule.

**In bucket requests**, for a batched leaf under steady adds, per
`flush_every`:

| What | Requests |
|---|---|
| The first add after a flush sets the alarm | 1 index PUT, before that segment's own PUT (that segment takes two round trips) |
| The alarm fires and is consumed | 1 index DELETE of the retired entry, after the next acknowledgement *(inferred for an alarm that becomes none: ADR 0034 section 9 states the retirement for an entry replaced by another)* |
| The seal | no request of its own: it waits for segments the leaf uploads anyway |
| The `apply` and the deletes after it | none: one event on the parent, one plain write on each side |

So a busy leaf pays **one index PUT and one index DELETE per
`flush_every`** (up to two of each since 0.16, to be measured in
0.16.1's T1: see the
[amendment of 2026-12-17](#amendment-of-2026-12-17-an-add-pulls-the-flush-in);
a leaf with a backlog pays more from 0.16.1, see the
[second amendment of 2026-12-17](#second-amendment-of-2026-12-17-a-tree-always-makes-progress))
on top of its segments, which it uploads at about one
per round trip whatever the tree does.

**In time.** The seal waits for one upload when the uploader is idle,
two when a segment is in flight, three at most (ADR 0034, section 4).
The leaf runs no other event meanwhile: adds wait in its mailbox. With
the call, a flush holds the leaf for about 110 to 240 ms at the three VPS’
p50, and for one to three seconds at its p99. At `flush_every = 2 s`
that is 5 to 12 % of the leaf's time at p50. A caller's `add` that
arrives during a flush waits that long, and a leaf's mailbox is
bounded: past its queue a call fails with `callee overloaded`
(`actor/routing.rs`). The rate at which a slow flush turns waiting
adds into refusals is not measured ([Not settled](#not-settled), 8). The workload of
section 9 measures both. This is why the default is 2 s and not the
room's 20 ms.

**A lone add** is the worst case per add: its own segment and index
PUT, then the alarm (a DELETE, the seal's segment, the call, the
parent's own cycle), then one confirm cycle (an index PUT, a DELETE, a
call, a segment for the delete). About five PUTs and two DELETEs on the
leaf for one increment, against one PUT in a plain counter. A tree is
for series that are hot; a cold counter should stay an actor.

**A strict leaf** uploads every add before its next event starts: one
round trip per add, about 18 adds a second next to the bucket, and its
seal ships only the sealing event. It works and loses at most the add
under way, but it is not what a tree is for. Leaf and sum classes
should be `writes = "batched"`. A strict root is correct too, and holds
about 16 children at `flush_every = 1 s` *(derived from 18 events a
second, not measured)*.

### 5. What a batched leaf may lose

An `add` is one event: a transaction that adds to `pending` and commits
with a plain `exec`, answered `204`. In a batched leaf it is
acknowledged before it is uploaded.

**Lost with the leaf's node: the adds acknowledged and not yet in the
bucket**, which is ADR 0034's bound (section 3) unchanged. With `r` the
bucket's round trip:

- with a healthy bucket, the adds of about the last `r` to `2r`, and
  `3r` for the one segment per `flush_every` that also publishes the
  alarm's entry. A leaf's adds are short events, so the bound's `e` is
  small; a flush is long, but no add is acknowledged during one;
- under a stalled bucket, up to `--max-unsent-age` (500 ms) plus two
  events.

In counts, at 100 adds a second per leaf (the scale section 9's T3
reports its rate against) and `r` = 55 to 80 ms: 6 to 24 adds per
leaf, so about 120 to 500 for a node holding a third of 64 leaves
*(derived)*. The two-hour batched soak on the same three VPS (commit
`57b76c2`) lost 785 plain increments over 39 kills.

**The loss is an undercount of adds, never a duplicated add.** For
nonnegative amounts without saturation, the numeric sum is also never
above the adds made. With negative amounts, losing a negative add can
leave a larger sum; the numeric inequality does not apply. A lost add never
reached a seal, so nothing above the leaf ever counted it. Nothing
sealed is lost (section 3), on any node's death.

**What does not lose.** `add_durable` commits with `exec-durable` and
answers once the bucket holds the add: one upload per call, at a strict
actor's pace on that leaf while they last. It also makes every earlier
add of that leaf durable. An app uses it for the adds it cannot lose
(a charge) and plain adds for the rest (a view).

**What can count twice: the caller's own retry.** A caller that gets no
answer and sends the add again may have it counted twice; the leaf
keeps no ids in this version ([Not settled](#not-settled), 1).

**An alarm that fires from a setting never acknowledged** (ADR 0034,
section 12) is harmless here: the handler seals what the database
holds, durably, before it sends anything.

**Bounds, so that nothing is dropped in silence.** `pending` holds at
most 16,384 series. An `add` that would pass it answers `503 full` and
sets the alarm to now. A middle that is full answers `503` to `apply`;
the child keeps its batches, stops sealing at 4, and its own `pending`
fills in turn. Pressure travels down to the callers as refusals.

### 6. The directory: the tree's size, and routing

**The map.** A tree's map is the directory actor `agg:<tree>`. Its
owner is the root, because the root creates it (the directory takes the
owner from `x-wasmkeep-caller`). Entry targets are leaf addresses;
`meta` is empty.

**`setup(leaves)`** is a request to the root, from the front or an
operator's script. The root records the wanted count with
`exec-durable` and sets its alarm to now. Each `on-alarm` then does one
step: `entries()` (or `create`, naming leaf 0, on a `404`), and if the
map has fewer entries than wanted, one `split` of the widest entry (the
lowest `lo` among equals) at its midpoint, naming leaf `n` = the
entries so far, with `expect` = the version read and `op` = `s<n>`. An
unknown outcome is settled by the next step's `entries()`. The
directory is the record of how far the shape got; the root keeps none.

Ranges are equal only for a count that is a power of two: three
leaves cover a quarter, a quarter and a half. The two routes that use
the map then load leaves unevenly; `setup` takes any count, and the
docs recommend a power of two.

A tree only grows. `setup` with a smaller count answers `409`. Growing
needs no move of data and no call to a leaf: a new leaf starts empty,
and the leaf that covered its range keeps what it holds and sends it up
as before.

**Any leaf is the right leaf.** Sums commute, and a leaf's parent
depends only on its name. An add sent to a leaf that does not cover its
point, to a leaf the map does not name yet, or by a caller with an old
map, is counted once like any other. **Routing decides only how evenly
the leaves are loaded.** So a stale route is safe, and the client
offers three:

| Route | Calls per add | For |
|---|---|---|
| `Leaves(n)`: leaf `(point(key) * n) >> 64` | 1 | a front: `n` is a constant of the app or an `env` value |
| `Snapshot(map)`: `Map::lookup` on a copy | 1 | an actor that keeps the map in memory and reads `entries()` again now and then |
| `Directory`: `lookup(point(key))` first | 2 | a caller that must follow a growing tree at once |

`key` is any bytes that spread the callers (a user id, a client
address); `point` is the directory's, with its shared vectors. A front
uses the client as an actor does: the SDK's `actors` is the front's
when the crate is built without its `actor` feature (`lib.rs`), and
the TypeScript room client is already used from a front
(`examples/ts-big-room/src/front.ts`). A front reads `n` with
`env.get`.

**The `Directory` route puts every add through one actor**, the
directory, whose lookup loads the whole map
(`directory.rs`, `handler::load`). A tree routed that way takes no more
adds than its directory answers lookups, which is likely no more than
one counter takes. This is ADR 0040's open question 5 met in earnest.
This record does not answer it with a host read path: it routes around
it, because for sums it can, and measures the ceiling (section 9, cell
T4). Sharding cannot route around it, and inherits the question.

### 7. Reading

`read(series...)` and `list(prefix, after, limit)` are requests to the
root and answer its `totals`. `stats` answers the root's local counters (it does not collect counters
from descendants):
children, batches applied, repeats skipped, gaps, saturations, the
largest `have - durable`, series held, and the shape wanted and
reached.

**How late.** An add is in the root's rows at most `flush_every` plus
one flush after its answer, for a leaf that reports to the root; a
middle adds its own `flush_every` and flush. At the defaults: about 2 s
and 4 s, plus the uploads. A read never sees a batch in part: an apply
is one transaction.

The root is one actor: reads and applies share its events. A page that
many clients poll is cached by the front's answer headers, not read per
client.

### 8. The API

**Rust**

```rust
use wasmkeep_sdk::aggregate::{self, Client, Config, Route, Total};

// The leaf class and the sum class: the same code, deployed twice.
struct Node;
fn config() -> Config { Config::new() }           // classes "leaf", "sum", "directory"; flush_every 2 s
impl wasmkeep_sdk::Actor for Node {
    fn on_init() -> Result<(), String> { aggregate::node::init().map_err(|e| e.to_string()) }
    fn on_alarm() -> Result<(), String> { aggregate::node::on_alarm(&config()).map_err(|e| e.to_string()) }
}
impl wasmkeep_sdk::http::Guest for Node {
    fn handle(r: wasmkeep_sdk::http::IncomingRequest, o: wasmkeep_sdk::http::ResponseOutparam) {
        aggregate::node::handle(&config(), r, o)
    }
}
wasmkeep_sdk::export!(Node);

// A caller (a front or an actor):
let views = Client::new("views").route(Route::Leaves(64));
views.add(user_id.as_bytes(), &[("total", 1), ("page:42", 1)])?;
views.add_durable(user_id.as_bytes(), &[("paid", 250)])?;
let totals: Vec<Option<Total>> = views.read(&["total", "page:42"])?;   // Total { count: u64, sum: i64 }
let (page, more) = views.list("page:", None, 100)?;
views.setup(64)?;                                                       // once, or to grow
```

`aggregate::Node` is the same class ready-made with the default
`Config` (`wasmkeep_sdk::export!(aggregate::Node)`), as
`directory::Directory` is. `Client::with(config)` names other classes.
An `add` takes at most 64 amounts. Errors: `Full`, `Forbidden`,
`Conflict`, `Invalid`, `Call`, as the directory's.

**TypeScript**

```ts
import { aggregate } from "@wasmkeep/sdk";

// leaf.ts and sum.ts
export default aggregate.define({ flushEveryMs: 2000 });

// a caller
const views = new aggregate.Client("views", { route: { leaves: 64 } });
views.add(userId, [["total", 1n], ["page:42", 1n]]);
views.addDurable(userId, [["paid", 250n]]);
const [total] = views.read(["total"]);            // { count: bigint, sum: bigint } | undefined
const { entries, more } = views.list("page:", undefined, 100);
views.setup(64);
```

**Rust preview encoding.** Integer fields are big-endian `u64`; signed
sums use their two's-complement bits. Strings and nested batch bodies use
`wire` byte-string framing. A batch starts with its series count, then
`(series, count, sum)` in UTF-8 byte order. An apply starts with its batch
count, then `(seq, batch body)` in increasing sequence order; its answer
is `(have, durable)`. Counts use all 64 bits of SQLite INTEGER storage,
with unsigned arithmetic in the SDK. The confirm wait doubles from twice
the interval, capped at 60 s even when the interval itself exceeds 30 s.

Requests use the root-relative path prefix `wasmkeep-aggregate/v1/`, framed
with the SDK's `wire` module like the directory's. From 0.16 the prefix
is frozen: a `v1` caller of any SDK and release reaches a `v1` node of any
other ([amendment of 2026-12-14](#amendment-of-2026-12-14-the-v1-wire-is-settled)).

**Shared test vectors**, in `crates/wasmkeep-sdk/src/aggregate/`, read
by the Rust tests with `include_str!` and by the TypeScript tests from
the same path, as the directory's and the room's are:

| File | A line is | Checks |
|---|---|---|
| `batch-vectors.txt` | a list of adds, then the sealed body in hex | merge, saturation, byte order of series, the cut (128 series, in turn, from 0.16.1), the bytes |
| `apply-vectors.txt` | `have`, `durable`, the `seq` list of a request, then the new `have`, which were applied, gaps | skip, apply, gap, the answer |
| `flush-vectors.txt` | a node's state and the durable point's outcome, then what `on-alarm` does: seal or flush, send or not, deletes, the next alarm | section 4's steps, as a pure function with the clock given |
| `send-vectors.txt` | an outbox, the parent's `have` and `durable`, the call that fails, then each call's sequences, what is left, the parent's `have` | one new batch per call, oldest first (from 0.16.1) |
| `shape-vectors.txt` | a leaf count, then the cuts in order, each leaf's address and parent; and `key`, `n`, then the leaf `Leaves(n)` picks | the widest-first cut, names, the fan-in, the route |
| `wire-vectors.txt` | a message, its body in hex, then what a `v1` decoder reads from it, or `invalid` | the bytes of every request and answer, trailing bytes ignored, short bodies refused (from 0.16) |
| `client-vectors.txt` | a call's outcome, then the client's error and whether an add tries the next leaf; a route and a point, then the next leaf | the client's errors, its one retry (from 0.16) |

**The example**, `examples/ts-page-views`: the three classes (a release's
components from 0.21), a front with root-relative routes `POST hit/<page>` (an `add` of `total` and `page:<page>` keyed by
the client's address), `GET counts` (a `read`, with `Cache-Control:
max-age=1`), `POST setup`, and one static page that shows the counts
and refreshes them. Icons, if any, are inline SVG. Its README gives the
`serve` line with `--writes leaf=batched --writes sum=batched`.

### 9. The workload and its targets

Written before any run. Three VPS run one node per OVH VPS-2 (4 vCPU, 8 GB),
next to their bucket, one generator per machine, adds sent through each
node's front with `Leaves(n)`, no retry by the generator: an add
without an answer is counted `unknown`. Every add carries `total` and
one of 1,000 `page:` series drawn with a skew. T0, T1, T2 and T4 send
plain adds only: a durable add holds its leaf for a bucket round trip,
and a knee found with them would measure the bucket. T3 alone adds
`add_durable` calls to `paid`, at 2 a second per leaf beside its plain
adds. Both classes batched, defaults otherwise.

A **knee** is the highest step, of 120 s, at which 97 % of the offered
adds are acknowledged with p99 at or below 500 ms.

| Cell | Shape | What runs | Target |
|---|---|---|---|
| T0 | 1 leaf, the root | steps to the knee | none: it is the baseline, one hot actor behind the same front |
| T1 | 64 leaves, the root | steps to the knee, then 900 s at half of it | knee at least 4 times T0's. After the stop and 10 s: `total`'s count at the root equals the adds acknowledged, to the unit, when `unknown` is 0, and lies between acknowledged and acknowledged plus `unknown` otherwise; `gaps` 0. An add visible at the root within 6 s at p99 (a prober adds to a series of its own and reads every 100 ms) |
| T2 | 256 leaves, 3 middles, the root | 900 s at T1's rate | the same equality; visible within 10 s at p99 for a leaf under a middle |
| T3 | T1's shape, at half T1's knee (reported as adds a second per leaf) | 3,600 s, one node killed every 3 min and kept down 75 s, as the soak: 20 kills | **never above**: every series at most acknowledged plus `unknown`. `paid` at least its acknowledged count: no durable add lost. Plain adds short by at most what that node's leaves acknowledged in the 2 s before the kill, per kill, each reported. `gaps` 0 |
| T4 | T1's shape, route `Directory` | steps to the knee | none: reported beside T0 and T1. It is the measurement ADR 0040's open question 5 waits for |

Reported with every cell, each beside the row of the three VPS’ envelope
it belongs to (bucket requests per node, the counter's durable write):
bucket requests per add; index PUTs per leaf per second, expected at
most `1 / flush_every`; the share of a leaf's time spent in `on-alarm`;
the p99 of an `add`; and, after the load stops, the time until the tree
makes no bucket request, expected within 5 min and then equal to the
envelope's "bucket requests per node at rest".

The 4 of T1 is a chosen threshold, not a derived one: a tree that does
not take several times one actor's adds on three small nodes is not
worth its staleness. **Trees stay a preview until T1, T2 and T3 pass on
three VPS.**

### 10. Tests

- Unit tests in both SDKs over the four vector files.
- A model test in Rust, as the directory's "arbitrary sequences": leaves,
  a middle and a root as pure states; random adds, alarms, lost
  answers, repeated requests, and a node put back to its last durable
  point at any step. After every step: no series at the root above the
  adds made; after a quiet end with no rollback: equal to them; after
  rollbacks: equal to the adds whose seal or durable add was reached.
- One node, real guests (`crates/wasmkeep-server/tests/aggregate.rs`):
  three leaves and a root, 1,000 adds, the totals; a growth from 3 to
  70 leaves under adds (a middle appears); an `apply` replayed by hand
  is skipped; a caller that is not a child gets `403`; `Leaves(8)`
  against a map of 3; a persisted-outbox restart test with a manually
  inserted batch. A separate test interrupts the actual SDK alarm after
  its durable seal and before sending, checks the local sync, reopens the
  same disk, and verifies exact batch bytes, `next_seq`, replay suppression,
  and eventual deletion. These are local-disk restarts, not bucket recovery
  or process-kill tests. Further real-guest tests exceed a configured 16 KiB
  query-result cap and exercise unsigned counts through `u64::MAX`, both
  signed sum bounds, SQL reload, and replay-stable saturation counters.
- A cluster test with a kill is the three VPS’ T3; a small one in CI is
  optional, depending on its running time.

### 11. No WIT change and no host call

The module uses, from `wasmkeep:actor@0.2.0` as it is:
`storage.exec`, `storage.exec-durable`, `storage.query`,
`storage.flush`; `alarms.set-alarm`, `alarms.get-alarm`;
`actors.call`, `actors.self-address`; the `x-wasmkeep-caller` header;
and the wall clock the SDK's `now_ms` reads. These interfaces are defined in
`crates/wasmkeep-sdk/wit/actor.wit`. `flush` needs
nodes of 0.5.0 or later, as any batched class does.

The existing interfaces cover three requirements:

- **A second timer.** One alarm carries the flush, the confirm wait and
  the shape, because each `on-alarm` does all that is due and sets the
  earliest next one.
- **A question to the host, "is my write durable yet".**
  `storage.flush` answering `ok` is that answer, and the `durable`
  column is built on it alone.
- **A directory read that is not an event** (ADR 0040, open question
  5). Not needed for sums, by section 6. If T4 shows the directory to
  be the ceiling, that is a finding for sharding's record, not a change
  here.

No stored format of the node changes, no gate is added, and a rolling
upgrade sees nothing. The tree's own tables and its wire are the SDK's,
versioned by the path prefix.

## Consequences

- A hot total becomes many small actors and one late reader. The total
  is exact for everything sealed, and short by a bounded, reported kind
  of loss otherwise; it never duplicates a sealed batch. Numeric undercount bounds apply to
  nonnegative amounts without saturation.
- A read is 2 to 4 s late at the defaults, and a tree cannot be asked
  for better.
- A leaf stops for its flush: an `add` can wait a bucket round trip or
  three, once per `flush_every`.
- A cold series through a tree costs several times a plain counter.
- A tree only grows, and an unused leaf stays in the bucket as a small
  database.
- A retried add can count twice.
- The fan-in is fixed at 64 and the tree at two levels above the
  leaves' adds: 4,096 leaves at most.
- The app deploys two more classes, both batched.

## Alternatives

- **A durable apply at the parent** (section 3).
- **A leaf reports its running totals, not deltas**, and the parent
  keeps each child's last report. Idempotent with no seal. But a leaf
  then keeps every series it ever saw, a parent keeps every series per
  child, and after a cold start a leaf must send all of them again or
  the parent stays above what the leaf holds.
- **An epoch per cold start**, as the room's, in place of the durable
  seal. It voids numbers; it cannot void sums a parent already added
  and passed on.
- **A parent that pulls from its children with `call-many`**, as the
  pusher pulls from the room. Sixteen at a time, downward: a child
  cannot then also call up, flushes wait for the slowest child, and a
  quiet tree needs an alarm at the top to keep asking.
- **The leaf's parent in the directory entry's `meta`**, passed along
  with each add. It lets the root re-parent leaves, and then a batch
  sealed for one parent meets another: a sequence per pair, for a
  freedom the tree does not use.
- **Flushing inside an `add` when enough time has passed.** The last
  adds before a quiet period still need the alarm, so the alarm is set
  anyway and nothing is saved.
- **A lookup per add as the only route.** Section 6.

## Docs to change when accepted

A page for the pattern (what a tree promises, the three routes, the
loss), [Designing for hot actors](../build/hot-actors.md) (the
row "one counter every request adds to"), [languages](../build/languages.md),
the API reference, [benchmarks](../about/benchmarks.md) once the cells are
run, the ROADMAP item. ADR 0040's open question 5 gains a pointer to
T4.

## Not settled

1. **Ids on adds**, so that a caller's retry is not counted twice: a
   table of recent ids per leaf, lost with the leaf's plain writes like
   the adds themselves, and split by any change of route.
2. **Shrinking**, and ending a leaf that is no longer named. A leaf
   that deletes itself and is then sent an add starts again at `seq`
   1, below its parent's `have`; it needs a life id in the key. Until
   then nothing ends a node by itself: an idle limit does not apply to
   it (from 0.18.4; before, a leaf that expired lost all later adds, each
   answered `204`).
3. **A restore of the app to an earlier point** leaves parents and
   children at different moments. A gap is counted. A child behind its
   parent goes on from the clock since 0.19.3
   ([amendment of 2026-12-26](#amendment-of-2026-12-26-a-node-that-was-put-back)).
4. **Removing or expiring a series.** `totals` grows with the names the
   app invents.
5. **Other aggregates** (minimum, maximum, distinct counts by sketch),
   and a fan-in or `flush_every` chosen from T1 and T2 instead of
   written down.
6. **A read that does not take a root event**, if polls and applies
   compete at the root.
7. **Whether `flush_every` should stretch by itself** when the bucket
   is slow, since a flush's length is the bucket's.
8. **A leaf's mailbox during a slow flush.** Whether adds waiting
   through a flush of several seconds reach the queue's bound and fail
   as `callee overloaded`, and at what rate per leaf: T1's 97 % is where
   it shows. The client's answer is settled in 0.16: it tries the next
   leaf once ([amendment of 2026-12-14](#amendment-of-2026-12-14-the-v1-wire-is-settled)).

## Implementation stages

Each stage includes tests; the Rust module's vectors are the
TypeScript port's specification.

- **A1. The pure core, Rust.** Merge, batch bytes, `apply`'s decision,
  `on-alarm`'s decision, the shape. Proof: the four vector files and
  the model test.
- **A2. The node and the client, Rust.** Proof: the one-node server
  test.
- **A3. TypeScript**, from the vectors. Proof: the same vectors, and
  the one-node test's guests built from TypeScript.
- **A4. The example.**
- **A5. The three VPS workload** (T0 to T4), in a run on three VPS.
  Without it the pattern ships as a preview.

## Amendment of 2026-12-14: the v1 wire is settled

From 0.16 the tree's wire is an interface between releases, not an
internal of one SDK. No WIT change, host call, format row or gate; the
tables stay at version 1 (`conformance/schema/patterns.json`).

- **The prefix `wasmkeep-aggregate/v1/` is frozen** as the preview wrote
  it. "Both ends are built from one SDK version" is withdrawn: a `v1`
  caller of any SDK and release reaches a `v1` node of any other, and an
  app rebuilds its `leaf` and `sum` classes and its callers in any order.
  A tree built by the 0.11 to 0.15 SDKs is read as it is. A change of
  bytes is a `v2` prefix beside `v1`, never an edit.
- **Trailing bytes.** A `v1` decoder reads the fields it knows and
  ignores every byte after them: at the end of a message, and at the end
  of a nested body (a batch in an `apply`). Items past a list's count are
  trailing bytes too. A body that ends inside a field it needs is
  invalid. So a later optional field goes at the end of a message and
  needs no `v2`. The SDKs before 0.16 refuse any byte after the fields:
  a later field in an answer they read is written only to callers that
  show they read it, or once those SDKs are no longer supported.
- **The client's errors**, the same in Rust and TypeScript, for every
  call:

  | Outcome | Error |
  |---|---|
  | `200`, `204` | none |
  | `400`, or an answer that does not decode | `Invalid` (`invalid`) |
  | `403`: the caller is not a child of this tree | `Forbidden` (`forbidden`) |
  | `409`: `setup` below the shape reached | `Conflict` (`conflict`) |
  | `503`: the leaf's series are full | `Full` (`full`) |
  | any other status; a failed or timed-out call | `Call` (`call`) |

- **One retry, the one behaviour change.** An `add` or `add_durable`
  whose leaf never ran it (the host's `callee overloaded`, `429` from a
  leaf on another node, or the leaf's `503`) tries the next leaf once,
  with the same body, and reports that attempt's outcome: any leaf is
  the right leaf (section 6). The next leaf follows the first in the
  order of points and wraps: `(i + 1) mod n` for `Leaves(n)`, the entry
  at the first one's `hi` (or at 0) for `Snapshot` and `Directory`. A
  tree of one leaf has none. A call that failed otherwise or timed out
  may have been applied and is never retried.
- **The specification** is the vector files of section 8, two of them
  new: `wire-vectors.txt` (the bytes of each message as every `v1` SDK
  writes them, the 0.15 SDKs included, and what a decoder reads) and
  `client-vectors.txt` (the errors and the retry).
  `conformance/patterns/README.md` lists them for other SDKs.
- **Across releases**, `crates/wasmkeep-server/tests/aggregate.rs` runs
  one node with a tree whose classes are built from the published 0.15.0
  SDK and a caller built from this one, the other way round, and with
  leaves of one release under a root of the other.

## Amendment of 2026-12-17: an add pulls the flush in

Section 4 said an event that finds an alarm pending does not touch it.
Under steady adds that held a leaf's flush to the confirm wait: after a
seal and a send, nothing is pending and the batch is unconfirmed, so
`on-alarm` sets `now + confirm wait` (4, 8, 16, 32 s, then 60 s), and
the adds that arrive meanwhile wait for it. A leaf sent about one batch
a minute instead of one every `flush_every`
([#728](https://github.com/WasmKeep/wasmkeep/issues/728)).

- **An `add` or an `apply` sets the alarm to `now + flush_every`** when
  none is pending or the pending one is later. It never moves an
  earlier alarm later. So the next flush comes `flush_every` after the
  first add that follows a flush, and a batch holds about `flush_every`
  of a leaf's adds.
- **The confirm wait is unchanged** for a node that gets no new event:
  an unconfirmed outbox with nothing pending is still retried at 4 s
  doubling to 60 s.
- **A failing `on-alarm` while adds still succeed.** With replication
  stopped an add fails at its first `storage.query`, before it sets any
  alarm, so that case is unchanged. The reachable case is an `on-alarm`
  that fails while adds succeed: a CPU-budget trap or a wall-time cut on
  a leaf or middle with a large pending set, or a load or seal error.
  The host retries it at 1 s doubling to 5 min (ADR 0009, section 3),
  but the add's `set-alarm` also resets the host's failure count. So the
  retries go 1 s, 2 s, then about 2 s with the count reset, repeating:
  one try about every 1.7 s for as long as adds arrive, instead of
  backing off to 5 min (about 3 % of a core per stuck node). It
  recovers within 2 s once `--cpu-budget-ms` is raised.
- **Bucket requests.** The committed alarm now changes twice per cycle
  (the confirm wait at the end of `on-alarm`, then the add's pull-in),
  and the alarm index publishes on every change of time. So a busy leaf
  may pay up to 2 index PUTs and 2 DELETEs per `flush_every`, not the 1
  and 1 of section 4's table; to be measured in 0.16.1's T1. A leaf with
  a backlog pays more from 0.16.1 ([second amendment of 2026-12-17](#second-amendment-of-2026-12-17-a-tree-always-makes-progress)).
- **A busy leaf now does one durable seal every `flush_every`** (2 s)
  instead of about one a minute (with a backlog, up to four or five from
  0.16.1: [second amendment of 2026-12-17](#second-amendment-of-2026-12-17-a-tree-always-makes-progress)): the design's intent, and about 30
  times what 0.15 did. So an add's p99 behind a flush, and open
  question 8 (adds queued behind a flush reaching `callee overloaded`),
  are now exercised.
- No change to the wire, the vectors or the seal (1,024 series).

## Second amendment of 2026-12-17: a tree always makes progress

In 0.16.0 a tree of TypeScript nodes could stop applying for good
([#728](https://github.com/WasmKeep/wasmkeep/issues/728)). The root's
apply cost about 8 ms plus 0.26 ms a series on QuickJS, so its 50 ms
budget held about 150 new series, while a leaf sealed up to 1,024 into
one batch. An `apply` carried the whole outbox and was applied all or
nothing: a trap rolled it back, the child sent the same bytes again, and
the root trapped again, for ever. A leaf with about 1,000 series pending
trapped too, because every add loaded and copied all of `pending` and the
outbox. Nothing was lost: the adds stayed in the leaves.

The changes below are the sender's or the node's own. **The wire does
not change**: `wire-vectors.txt`, `apply-vectors.txt` and
`client-vectors.txt` are untouched, and a 0.16.1 root still applies what
a 0.16.0 child sends. What a node chooses to do is in the other files,
and some of their lines change here: the `cut:` lines of
`batch-vectors.txt` (where a seal cuts) and three lines of
`flush-vectors.txt` (when the next alarm is), with one line added there
and a new file, `send-vectors.txt`.

**The seal (section 3).** A batch holds at most **128 series**, and one
`on-alarm` seals **one** batch. A seal starts after the last name it
sealed (kept in the meta row) and wraps to the first, so every series is
sealed in its turn; the batch itself is in byte order, as the wire
requires. Taking the first names in byte order every time, as 0.16.0
did, sealed the same names every cycle once more series were hot than a
cycle moves, and a name late in byte order (the page views' `total`,
after every `page:`) reached the root only when the adds stopped. A
decoder still accepts 1,024 series: that bound is the wire's, 128 is
what a 0.16.1 node writes. 128 is set by the child's cost, not the
root's: on QuickJS a seal costs about 0.5 M fuel a series (a seal of 128
about 70 M), while a 0.16.1 root applies 128 new series in 34 M.

**The send (section 4, step 4).** A child sends **one new batch per
`apply` call**, oldest first, at most five calls an alarm, and stops at
the first call that fails, times out or answers anything but `200`, so a
later batch never reaches the parent before an earlier one. The first
call of an alarm carries the oldest batch alone; each next call carries
the outbox up to the first batch above the `have` the parent last
answered. The batches before it are repeats the parent skips, and they
are there on purpose: a parent whose node died between two calls comes
back at its durable state, without the applies it answered for, and a
call carrying the new batch alone would be applied over the gap and the
lost batches skipped as repeats for ever. With them, it applies them
again, in order. `send-vectors.txt` gives the calls for an outbox and a
parent's answers.

**The next alarm (section 4, step 5).** With rows pending and room in
the outbox, after a seal or after an answer that freed room, the alarm
is set to now: the child seals and sends again at once instead of a
whole `flush_every` later. A full outbox waits for its parent's
confirmation. The confirm wait starts over at twice `flush_every` when
an answer confirms a batch (the child deletes one) or the alarm sealed a
new one; it backs off to 60 s only for an outbox that does not change.
Under steady adds the outbox always held the newest batch, so the wait
climbed to 60 s, and the last batch after the adds stopped waited that
long to be confirmed; now about 4 s. In `flush-vectors.txt`: a
confirmed answer gives 5 s, not 9 s; an answer that freed room with rows
pending gives now, not 3 s; a seal that fills the outbox no longer gives
now; one line is added.

**The receiver (section 3, step 3).** A batch at or below `have` is
skipped without being decoded (0.16.0 decoded every batch of a request,
skipped ones included, up to four times). So a malformed batch at or
below `have`, which 0.16.0 refused with `400`, is now skipped and the
request answered `200`; a malformed batch above `have` still refuses the
request whole. One UTF-8 decoder serves every string, and the rows an
apply writes or deletes go in statements of up to 64 rows.

**A node reads what it uses.** An add reads the rows of its own series
and counts `pending` only when it adds a new series (the bound of 16,384
stays exact). A seal reads 129 rows from its cursor. A middle's apply
reads the series of the batches it applies. A sealed batch's row is
written once and never compared again.

**Measured** (QuickJS, `examples/ts-page-views` built with each SDK, the
same workstation, fuel as Wasmtime counts it, milliseconds as the node's
event histogram reports them):

| Event | 0.16.0 | 0.16.1 |
|---|---|---|
| Root, one batch of 64 new series of about 110 bytes | 185 M fuel, 15.4 ms | 18 M fuel, 2.5 ms |
| Root, one batch of 128 new series | 368 M fuel, 29.2 ms | 34 M fuel, 4.1 ms |
| Root, 128 new after 3 batches it holds | (not sent; traps) | 34 M fuel, 4.3 ms |
| Leaf add, 1,500 series pending | traps on the budget | at most 10 M fuel |
| Leaf alarm sealing 128 series | (sealed up to 1,024) | about 70 M fuel, 10 ms |

The issue's machine ran the same 0.16.0 applies 1.4 to 1.9 times slower
(18 ms at 39 series, 45 ms at 143). The tests below hold every event of
the leaf and the root at or below 100 M fuel.

**What a child moves.** At most four batches of 128 series wait for the
parent's confirmation, which comes on the parent's alarm, `flush_every`
after the apply. So a child moves up to 512 series per confirmation
cycle (two to four seconds at the default 2 s), about 128 to 256 series
a second. With more distinct series pending than one cycle moves, the
cursor takes each in turn: a series waits at most as many cycles as
there are 512s in the series pending, and none waits for the adds to
stop. `pending` holds each series once, whatever its rate, up to the
16,384 bound and `full`. So section 9's visibility within 6 s holds for
up to about 512 series pending on a leaf per confirmation cycle; with
1,001 hot series on one leaf, as in section 9's page views on few
leaves, one rotation takes 4 to 8 s. 0.16.1's T1 reports each leaf's
pending series beside the visibility it measures.

**What a backlog costs a leaf.** With one seal an alarm and the alarm set
to now while rows are pending and the outbox has room, a leaf with a
backlog runs up to four or five alarms per confirmation cycle, not one
per `flush_every`. Each is a durable seal and a change of the alarm's
time, so each can cost an index PUT and an index DELETE (section 4's
table and the first amendment of 2026-12-17 count one or two of each per
`flush_every`). A leaf whose series fit one batch is unchanged. 0.16.1's
T1 reports the seals and index requests per leaf under its load.

**Reads.** A root's `read` decodes and loads every name it is asked:
on QuickJS 100 names of about 110 bytes cost about 45 M fuel, and 1,000
cost 250 M to 1 G, past the budget on a slower machine. On TypeScript
roots keep a read to 100 or 200 names; the read path is not changed
here.
Changed since (#734): a root decodes a read's names in one pass, with
no decoder, re-encoding or regular expression per name when they are
printable ASCII. On QuickJS 1,000 names
of about 110 bytes now cost about 127 M fuel (454 M before), 100 about
17 M; a read of up to 1,024 names fits the budget.

**A tree that has stopped applying.** A trap rolls the parent's event
back, so the parent cannot count its own failures: the evidence is the
child's. A child (leaf or middle) logs, at most once a minute, that its
parent has confirmed none of its batches for 10 flush intervals, or
that five sends failed in a row, with the batches waiting. It keeps
these counts in its meta row after the stats; batches a 0.16.0 node left
are timed from the first 0.16.1 alarm. The `stats` answer does not
change: its ten fields are the frozen wire. On the node,
`wasmkeep_cpu_budget_exceeded_total` and
`wasmkeep_events_total{class="sum",kind="request",outcome="failed"}`
rising together are a sum node trapping on its budget.

**Across versions.** The cap is the sender's.

- A 0.16.1 root under 0.16.0 leaves applies their batches of up to
  1,024 series at about a tenth of 0.16.0's cost a series, so far more
  fit the budget, but a batch a 0.16.0 node sealed is never cut again
  (its sequence is what makes the apply exactly once). A tree already
  stuck drains with `--cpu-budget-ms` raised once, as in 0.16.0.
- 0.16.1 leaves under a 0.16.0 TypeScript root: a batch of 128 new
  series costs it 368 M fuel (29 ms on the workstation, 41 to 55 ms on
  the issue's machine), and the repeats of a later call more (546 M,
  41.5 ms, with one held). Such a root can stop applying until its class
  is rebuilt, and nothing is lost meanwhile. It is never worse than
  before the upgrade: a tree all on 0.16.0 at the same load already
  latches (a 0.16.0 leaf seals up to 1,024 series and sends its whole
  outbox; every 0.16.1 call is a part of that, in batches of at most
  128). So **rebuild the sum class first**, or both together. A Rust root
  takes either.
- The meta row of a 0.16.1 node is longer than a 0.15 SDK reads (its
  stats decoder refuses trailing bytes; 0.16.0's ignores them). Once
  0.16.1 has run, the leaf and sum classes roll back to 0.16.0 only.

**Tests.** `crates/wasmkeep-server/tests/aggregate.rs` runs the QuickJS
nodes under the default 50 ms budget:
`typescript_tree_drains_a_backlog_at_default_budget` (a leaf holds 1,000
series while its root is unreachable, then every series reaches the
root, with no trap and no event above 100 M fuel; 0.16.0 never applied
one), `typescript_tree_ships_total_beside_many_pages` (section 9's
shape: 3,000 adds of `total` and one of 1,000 pages; `total` is complete
at the root within 12 s of the last add; with the first-names seal it
was 0 after 12 s), `typescript_leaf_adds_stay_small_with_1500_pending`
and `typescript_root_applies_a_capped_batch_within_budget`. The model
tests of both SDKs send through the same loop as the node, lose a
parent's applies between two calls of one alarm, and check that every
series ships under steady adds to 1,001 series.

## Amendment of 2026-12-26: a node that was put back

A child put back by a restore numbered its next batches as others it had sent
since, and the parent skipped them as repeats: adds answered `204` were lost
([Not settled](#not-settled), 3). A node now goes on from the clock, in
microseconds, when it finds itself in another incarnation than the one that it
stored, before it numbers a batch. The parent sees a gap, counts one in `gaps`,
and applies the batch. The wire does not change: `apply-vectors.txt` has one line
more.

- `batches_missed` does not count a jump of 2^20 or more, since nobody knows how
  many batches that is. A parent of an older SDK adds the whole jump to it: that
  figure is then of no use, and its totals are right.
- **Adds that were pending at the restored moment are counted twice**, once from
  before the restore and once after: at most one flush interval of one node. A
  node cannot know whether they had been sent.
- **A middle that was put back** has forgotten what its children sent since.
  What they still keep, up to an outbox each, they send again, and it is counted
  twice. What the middle had confirmed to them and not yet sent up is lost.
- An older child under a new parent loses adds as before. The parent cannot tell a
  child that was put back from one that repeats itself.

## Amendment of 2026-12-26: the node is a component of the release

A node runs no code of the app, so there is one of it, in Rust, for every language:
`tree.wasm` (`examples/patterns/tree`), deployed as the leaf class and as the sum
class. Its settings are configuration, read at each event: a deploy that changes only
configuration does not run `on-init` again. TypeScript's `aggregate.define` was
deprecated in 0.21 and went in 0.22.

The tables, the batches and their numbers are the same in both SDKs, so the component
takes the place of TypeScript's class on its database. `tests/aggregate.rs` does it at
the two cuts of a flush: batches sealed and not sent
(`typescript_leaf_stopped_in_a_flush_is_ended_by_the_released_node`, which also goes
back to TypeScript), and batches that the root has and the leaf does not know of
(`typescript_root_skips_what_the_released_node_sends_again`).
