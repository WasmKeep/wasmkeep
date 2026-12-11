# 0052. Asynchronous variants of `wasmkeep:actor`

- Status: proposed (2026-12-10), not built.
- Milestone: `0.14.0` for this record. The build comes no earlier than
  `0.15.0`, and only in a release after one that shipped the
  experimental 0.3 world of ADR 0048; the [roadmap](../../ROADMAP.md)
  says which. "The release that builds it" below means that release.
- Follows: [ADR 0002](0002-wasmkeep-actor-wit-v0.1.md) and
  [ADR 0003](0003-websockets-wit-v0.2.md) (the package and its
  versions), [ADR 0025](0025-calling-several-actors-at-once.md)
  (`call-many`; "async calls: not decided here"),
  [ADR 0032](0032-external-databases-and-brokers.md) (sections 4, 5, 7,
  8 and 15: the connector package, calls one at a time, pools, limits,
  the gate), [ADR 0043](0043-rolling-upgrades.md) (section 2, the gate
  table and its "Guest interface" row),
  [ADR 0046](0046-a-write-acknowledged-once-another-node-holds-it.md)
  (what an acknowledged `exec-durable` means in a `peer-held` class) and
  [ADR 0048](0048-wasi-0-3-beside-0-2.md) (sections 2 to 6, 9 and 10,
  and its amendment of 2026-12-05).
- Amends, when built: ADR 0025, "Not decided here" (async calls are
  decided here, for 0.3 components); ADR 0032, section 5, "Calls run one
  at a time within an event" (no longer so for a 0.3 component that
  imports the asynchronous connector interfaces,
  [section 6](#6-several-connector-calls-in-one-event)); ADR 0048, "Not
  decided here" (the asynchronous version of `wasmkeep:actor`, and
  cancelling one call); ADR 0043, section 2, the "Guest interface" row
  ([section 9](#9-mixed-versions-the-word-the-floor-and-the-deployer)).

## Context

ADR 0048 lets a guest built for WASI 0.3 run several tasks inside one
event. It also found that a plain `wasmkeep:actor` import blocks the
whole instance while it runs: the guest bindings lower a function that
is not `async` in the WIT as a synchronous call, and the host function
holds the store until it returns. So a 0.3 guest can wait on two
outbound HTTP requests at once, but not on two durable writes, two
calls to other actors, or two connector queries. Its section 6 left
non-blocking calls to "a later, additive version" of the package, for
the slow imports first, linked only for 0.3 components.

The slow imports are the ones that wait on something other than the
local database:

| Import | What it waits on | Typical wait |
|---|---|---|
| `storage.exec-durable` | The bucket's upload of the commit, or the witness's fsync in a `peer-held` class (ADR 0046) | One bucket write, or one hop and an fsync |
| `storage.flush` | The bucket's upload of every earlier commit | One or more bucket writes |
| `actors.call` | Another actor's whole event, often on another node | One hop and the callee's event |
| `wasmkeep:connect` calls | An external database, through the node's pool | One round trip to it |

`storage.exec`, `storage.query`, the alarms, `env`, `self-address` and
`websockets.send` work on local state and return at once; nothing is
gained by making them asynchronous.

What must not change: an actor runs one event at a time, in arrival
order; nothing of an actor runs between its events; a component built
today keeps running, unchanged, in either world.

## Decision

### 1. A new package version, `wasmkeep:actor@0.3.0`, linked only for 0.3 components

- **`wasmkeep:actor@0.3.0` is `0.2.0` plus two interfaces.** Every
  interface of `0.2.0` is carried over with the same functions, types
  and meaning, word for word. Added: `storage-async` and `actors-async`
  ([section 2](#2-the-interfaces)). The version number is the package's
  own and has nothing to do with WASI 0.3; a minor step is used because
  the component model treats `0.x` minors as distinct versions, so no
  component built against `0.2.0` can be resolved against it by accident.
- **`0.2.0` stays, unchanged, in both linkers.** Every built component,
  and every 0.3 component that does not ask for the new functions, keeps
  importing `0.2.0`. ADR 0048's rule that `wasmkeep:actor` is one
  package for both worlds holds for `0.2.0`: `0.3.0` is an addition a
  0.3 guest may choose, never a requirement.
- **The 0.3 linker links both versions; the 0.2 linker links `0.2.0`
  only.** The host serves the interfaces both versions share from one
  implementation, bound under both names; only `storage-async` and
  `actors-async` are new host code, bound in Wasmtime's concurrent mode.
  *(Not verified: that the generated host bindings for two versions of
  one package coexist without renaming; the build's first hour checks
  it.)*
- **A component imports one version of the package, not both.** A
  component importing interfaces of `wasmkeep:actor@0.2.0` and of
  `@0.3.0` together is refused at deploy, naming both. The two versions'
  types are distinct to the component model, and a resource of `blobs`
  opened through one could not be passed to the other; refusing the mix
  is simpler than defining it.
- **The WIT copies.** `0.3.0` lives in its own file beside `actor.wit`
  in the copies used by the host (`crates/wasmkeep-wit`) and by each SDK
  whose toolchain builds a 0.3 component (the Rust SDK first). The other
  SDK copies do not carry it until their language is ported: their
  binding generators may not parse `async func` *(not verified per
  toolchain)*, and nothing in them could call it.
- **Connectors follow the same rule in their own package**
  ([section 6](#6-several-connector-calls-in-one-event)).

### 2. The interfaces

```wit
/// Non-blocking variants of the slow `storage` calls, for 0.3 components.
interface storage-async {
    use types.{value, sql-error};

    /// `storage.exec-durable`, whose wait does not block the instance.
    exec-durable: async func(sql: string, params: list<value>) -> result<u64, sql-error>;

    /// `storage.flush`, whose wait does not block the instance.
    flush: async func() -> result<_, sql-error>;
}

/// Non-blocking calls between actors, for 0.3 components.
interface actors-async {
    use actors.{request, response, call-error};

    /// `actors.call`, whose wait does not block the instance.
    call: async func(address: string, request: request) -> result<response, call-error>;
}
```

(The exact WIT is the
build's.) Separate interfaces, not functions added to `storage` and
`actors`, for ADR 0025's reason: a guest that does not use them does not
import them, and the deploy check sees the import by its interface name.

`calls.call-many` stays as it is, in both versions. A 0.3 guest that
wants several calls at once may use either; `call-many` keeps its own
limits, and the bounds of [section 4](#4-several-calls-to-other-actors)
count its entries.

`delete-self-durable`, `blobs` and the WebSocket functions have no
asynchronous variant in this version. A later one may add them, by the
same rules.

### 3. Durable writes and `flush` from several tasks

The statement is not asynchronous; only the wait for durability is.

- **The statement runs when the call is made**, on the actor's one
  SQLite connection, before the call first suspends, exactly as
  `exec-durable` runs it today: the same checks (inside a transaction
  only `COMMIT` or `END`; outside one no `BEGIN` or `SAVEPOINT`), the
  same statement deadline and the same SQL CPU budget. A call refused
  by those checks returns its error without suspending. So statements
  commit in the order the guest made the calls, and a later `query` in
  any task sees the write at once, as after `exec`.
- **The wait is for the commit's durable point**, with the same meaning
  per class as today: the bucket's upload in a strict class; the
  witness's fsync in a `peer-held` class, or the bucket when the tenure
  has no witness (ADR 0046); `exec` then `flush` in a batched class;
  fsync when the node has no bucket.
- **Answers come in commit order.** A call is answered `ok` only once
  every earlier commit of the actor is durable to the same level. The
  bucket's uploads and the witness's stream are already in order
  (ADR 0046); where a mechanism could resolve a later commit first, the
  host holds that answer until the earlier ones are answered. A guest
  that sees `ok` for its third write may assume the first two are
  durable.
- **An `internal` answers every pending wait.** When replication stops,
  or the node loses its hold on the actor, every pending
  `exec-durable` and `flush` of the actor is answered `internal`, with
  today's message, at once. Each write stays committed here, as with
  the synchronous call, and the actor is recovered by its next event as
  the synchronous call's `internal` says for its class: from the bucket
  in a strict or batched class; in a `peer-held` class through ADR
  0046's resolution of the witness's tail before the restore, never
  from the bucket alone, since an earlier call of the same event may
  already have been answered `ok` on the witness's fsync while its
  upload was still outstanding. If that resolution fails the actor stays
  unavailable, as ADR 0046 says; this record adds no other path.
- **A storage wait has no `timeout`.** `sql-error` has no such case,
  and none is added. Each wait keeps the bound and the error of the
  synchronous call it mirrors: `flush`'s wait ends with `internal` and
  "not durable: still uploading" while the upload goes on, as today;
  `exec-durable` waits as the synchronous call does in its class. A
  storage wait still pending when the event is cut is handled by the
  table of [section 5](#5-one-event-at-a-time-no-re-entrancy-nothing-after-the-event).
- **`flush` covers what was committed before the call**, in any task,
  as today: a `flush` started while an `exec-durable` waits answers
  after that write is durable. Its "not durable: still uploading" answer
  keeps its meaning and its wait bound.
- **Transactions are the connection's, not the task's.** The actor has
  one connection, so an open transaction belongs to the event, and a
  statement from any task runs inside it. An `exec-durable` other than
  `COMMIT` or `END`, or a `flush`, made while any task holds a
  transaction open, is refused with `not-allowed`, as today. The Rust
  SDK's guide says to keep a transaction inside one task, with no
  `await` between `BEGIN` and `COMMIT` other than the durable `COMMIT`
  itself.
- **`delete-self-durable` waits for nothing.** While an asynchronous
  durable wait of the event is pending, it is refused with
  `not-allowed`, changing nothing: the guest awaits its writes first. A
  delete that overtook a pending durable write would let the guest see
  `ok` for a write the delete then removed.

### 4. Several calls to other actors

`actors-async.call` is `actors.call` in every respect but the wait: the
same address rules, `x-wasmkeep-caller`, chain, signed hop between
nodes, body limits and errors.

- **Concurrent calls are siblings**, as entries of a `call-many` batch
  are (ADR 0025): each carries the caller's chain, none is in another's
  chain. A call naming the caller or an actor waiting in the chain is
  `reentrant`, at once. A cycle between siblings ends in `timeout` at
  the deadline, as ADR 0025 says for a batch.
- **At most 16 calls wait at once per event**, counting asynchronous
  calls, single `actors.call` (which in a 0.3 component blocks the
  instance, so it is at most one) and each pending entry of a
  `call-many`. A call past the bound returns
  `failed("too many calls: ...")` at once and starts nothing. This is
  ADR 0025's batch size, applied to what is in flight rather than to
  one list, so a guest cannot exceed with tasks what it could not
  exceed with a batch.
- **A `call-many` is admitted whole or not at all.** Before it starts
  any entry, the batch reserves as many call slots as it has entries,
  and its request bytes, against what the event has left. If either does
  not fit, every entry fails as ADR 0025 fails an oversized batch
  (`failed("too many calls: ...")`, or `too-large` for the bytes) and
  none starts. A batch never starts some of its entries for lack of room
  left by asynchronous calls.
- **Bodies in flight are bounded per event as for a batch**: the
  request bodies of waiting calls together at most 16 MB (a call that
  would pass it is `too-large` and is not sent), and the responses
  buffered for the guest and not yet taken together at most 16 MB (a
  response that would pass it is that call's `too-large`).
- **The deadline is each call's own**, computed when it starts as
  today: the event's wall from the event's start, less the margin kept
  to answer. A call started after that point is `timeout` at once. A
  call still waiting at its deadline is `timeout`, and the guest, its
  event not cut, can use the answers it has.
- **The callee's limits are unchanged**: its mailbox, the node's
  instance pool and admission. A fan-out of 16 opens 16 events, as a
  batch of 16 does; ADR 0025's note on chains of batches applies
  unchanged.

### 5. One event at a time, no re-entrancy, nothing after the event

ADR 0048, sections 2 to 5, apply to every call of this version without
exception.

- **One event at a time.** An asynchronous import lets the tasks of one
  event overlap their waits. It does not let the actor take another
  event while a task waits: the next event starts when this one has
  ended.
- **No re-entrancy.** A call back into the caller, directly or through
  its chain, is `reentrant`, at once, as in section 4.
- **Nothing outlives the event.** A call still pending when the event
  ends (the response complete, ADR 0048 section 4) is guest work still
  pending, so the instance is discarded, counted and logged, and the
  next event starts on a fresh instance. What happens on the host's side
  of each pending call is fixed, so that discarding the instance never
  leaves an outcome undefined:

| Pending when the instance is discarded | What the host does | What is true afterwards |
|---|---|---|
| `storage-async.exec-durable` | Drops the wait. The write is committed and uploads as any `exec` does | The write is kept unless replication then fails, as for `exec`. The guest never saw the answer |
| `storage-async.flush` | Drops the wait | Nothing changes: the writes it covered upload as usual |
| `actors-async.call` | Stops waiting, as at a `timeout` | The callee's event runs to its own end; its effects stand |
| An asynchronous connector call | Cancels it as ADR 0032, section 5 cancels a stopped event's call: the cancel request, the connection closed, not returned | The statement may have run: an unknown outcome the guest never saw |

  A guest that answers before awaiting its writes has told its client
  something it did not know. The metric of discarded instances
  (ADR 0048, section 4) shows it per class, and the SDK's guide says to
  await every call before the handler's body ends.

### 6. Several connector calls in one event

- **A new version of `wasmkeep:connect`**, the next minor after the one
  current when this is built, carries every interface of that version
  unchanged plus an asynchronous sibling of each connector interface
  (`postgres-async`, and `redis-async` if Redis is in the package by
  then), with the same functions, arguments, limits and errors. It is
  linked by the 0.3 linker only, under the same "one version, not both"
  rule as [section 1](#1-a-new-package-version-wasmkeepactor030-linked-only-for-03-components).
- **ADR 0032's semantics hold per call**: the deadline (the smaller of
  the call's own and the event's remaining wall less the margin), the
  hold check when the call starts, no statement ever sent twice, the
  row and byte caps, `unknown-outcome` and `timeout` meaning what they
  mean.
- **The pool's bounds hold, and one event gets its own.** Each
  asynchronous call takes a pooled connection as a synchronous one does,
  for the length of the call only, so concurrent calls of one event
  cannot deadlock on the pool: none of them holds a connection while it
  waits for another. Unchanged: at most `pool − 1` connections per class
  per binding on a node, at most 4 × `pool` calls waiting per binding,
  and the node's 256 calls in flight. Added: **at most 4 calls in flight
  per binding and 8 in all per event**; a call past either is
  `unavailable("too many calls in this event")` at once, nothing sent,
  so it is safe to retry. Without it one fanning-out event would take
  its class's whole share of a binding, and every other actor of that
  class on the node would wait on it.
- **A transaction across calls** (ADR 0032, section 6, if built) runs
  one call at a time: a call on a transaction while another call on it
  is in flight is `not-allowed`, and "one open transaction per event"
  stays.
- **Answers in flight count against the per-call caps only.** Up to 8
  calls of 8 MiB answers each may be buffered at once, 64 MiB on the
  host per event; the build measures whether a per-event cap on
  buffered answers is needed and adds it (`too-large` for the call
  that would pass it) if the guest's memory limit does not already
  bound it *(not measured)*.

### 7. Deadlines, cancellation and the CPU budget

- **At the event's deadline** the event is cut as ADR 0048, section 5
  says: the instance is discarded, which ends every task. Every pending
  call is then handled as in the table of
  [section 5](#5-one-event-at-a-time-no-re-entrancy-nothing-after-the-event).
  The client gets what a cut event gives today. An actor call's and a
  connector call's own deadline falls before the event's (the margin),
  so a guest that awaits them normally sees `timeout` and answers before
  the cut. A storage wait has no `timeout`
  ([section 3](#3-durable-writes-and-flush-from-several-tasks)): `flush`
  ends at its own bound, and a durable wait that is still pending at the
  cut is dropped by the table, its write committed.
- **A guest may cancel one pending call** with the component model's
  cancellation of a subtask. The host treats it as that call's
  abandonment, by the same table: a durable write stays committed and
  uploads; an actor call's callee runs on; a connector call is
  cancelled, its outcome unknown. If the call had already completed,
  the guest gets its result, as the component model specifies. The
  cancelled call stops counting against the bounds of sections 4 and 6
  once the host has stopped waiting (for a connector call, once the slot
  is released as ADR 0032, section 7, "closing", says).
- **What the caller sees, by case**, so that "unknown" is never silent:
  `ok` or an error when the call completes; `timeout` at the call's
  deadline; `internal` for a durable wait when replication stops;
  nothing at all when the instance is discarded (event end with pending
  work, deadline cut, CPU cut, trap), because nothing of the guest runs
  after that point. In the last case the outcome of a connector call is
  unknown, and ADR 0032's idempotency rules are what make a repeat safe.
- **The CPU budget** counts guest CPU in every task of the event against
  one budget, and a task suspended in one of these calls costs nothing
  (ADR 0048, section 5). The statement an `exec-durable` runs is
  counted as today. Host work while a call waits (uploading, the hop,
  decoding a connector's rows) is not charged, as for the synchronous
  calls.

### 8. The SDKs

- **Rust first.** The Rust SDK, built for the 0.3 target, gains
  `storage::exec_durable_async`, `storage::flush_async`,
  `actors::call_async` and the connector functions' `_async` siblings,
  each returning a future, behind the same feature that selects the 0.3
  world. Its build for 0.2 is unchanged and generates nothing from
  `0.3.0`.
- **The patterns stay synchronous** (workflows, key-value, queues,
  broadcast, trees and shards): they are correct today and gain little.
  A pattern moves to the new calls only with a measurement that shows it.
- **Other languages** follow when their toolchain builds a 0.3 component
  and its binding generator lowers `async func` (ADR 0048, Toolchains);
  `docs/languages.md` states which.

### 9. Mixed versions: the word, the floor and the deployer

- **A capability word, `actor-async`.** A node announces it when it
  links `wasmkeep:actor@0.3.0` and announces `wasi3`. Since `wasi3` is
  withheld without the operator's opt-in (ADR 0048, amendment, section
  6), so is `actor-async`. The asynchronous connector version brings its
  own word, `connect-async`, announced with `connect` and `wasi3`. Both
  names are proposals; the build may change them.
- **The deploy check.** A version in which any class imports an
  interface of `wasmkeep:actor@0.3.0` is refused while the app's upgrade
  floor (ADR 0043) is below the release that builds it or a live node
  of the app lacks `actor-async`; likewise for the connector version and
  `connect-async`. The floor half follows ADR 0032, section 15: it keeps
  out a node of the previous release that starts after the deploy, which
  could not link the component and would stay not ready. A rollback
  that brings such a version back, and a whole-app restore that brings
  it, pass the same check. `check_imports` learns both packages by
  version, as ADR 0043's "Guest interface" row requires for each new
  import.
- **A 0.2 component that imports `0.3.0`** (it neither imports nor
  exports any `wasi:*@0.3.*`, the classifier ADR 0048, section 1 uses
  to choose the linker; deploy, loading and `serve` use that one
  classifier) is refused at deploy: "class `<c>` imports
  `wasmkeep:actor@0.3.0`, whose asynchronous functions need a component
  built for WASI 0.3; build it for 0.3, or import `wasmkeep:actor@0.2.0`".
  `serve` given such a component exits with the same message. The 0.2
  linker does not link `0.3.0`, so it could not run anyway; the message
  is there so the cause is named.
- **A node without the opt-in** refuses a 0.3 component with ADR 0048's
  message, which names the flag; nothing is added here.
- **The deployer of an older release.** The check runs where the deploy
  is written. A component the deploy is given is linked by the
  deployer's own linker before anything is written
  (`ActorService::validate`), so a deployer of a release that lacks
  `0.3.0` refuses a new component importing it at link. The gap is the
  components it does not link: those a deploy keeps, those a rollback
  brings back, and those a whole-app restore brings. Those are judged by
  `check_imports`, which reads a kept component only when a live node
  lacks one of the words it knows, and `StorageImports::of` matches
  `wasmkeep:actor/storage` and `wasmkeep:connect/` at any version, so it
  would not see the new interfaces. Two things close that. First, **a
  precondition of the build**: from the release that ships the
  experimental 0.3 world on, every component a deploy publishes or
  reactivates (given, kept, rolled back to, restored) is checked for an
  import of a `wasmkeep:*` package version the deployer does not link,
  whatever words the live nodes announce, and refused, naming the
  package and saying a newer `wasmkeep` is needed. A deployer that has
  that rule refuses `0.3.0` without knowing it. Second, a CLI older than
  the app's floor is already refused before any write (ADR 0043,
  section 3), so once the app is finalized at the release that builds
  this, no older deployer writes to it at all. Between the two, the
  upgrade notes say to deploy, roll back and restore with the new CLI.
- **The kill switch** of ADR 0048's amendment, section 3, turns off
  `wasi3`, and with it `actor-async` and `connect-async`: an app whose
  deployed version imports `0.3.0` is not ready on those nodes until it
  is rolled back, as for any 0.3 component.
- **No bucket format changes.** A component is stored as today; the
  manifest gains no line. Nothing is written that an older node
  misreads, so there is nothing to remove later but the words.

### 10. What a front gets

Nothing yet. A front on 0.3 is refused until its linker is built
(ADR 0048, section 9). When it is, `actors-async.call` from a front
counts each pending call against the front's per-actor and per-node
bounds of ADR 0023 and ADR 0025, as an entry of a batch does, and the
16 per request of section 4 applies. That is decided with the front's
linker, not here.

## Failure cases

| Case | What happens |
|---|---|
| Replication stops with durable waits pending | Every pending wait is `internal` at once; the writes stay committed; the next event recovers the actor as its class does today, through the witness's tail in a `peer-held` class ([section 3](#3-durable-writes-and-flush-from-several-tasks)) |
| A `call-many` that does not fit beside pending asynchronous calls | Every entry fails, none starts ([section 4](#4-several-calls-to-other-actors)) |
| The node loses its hold on the actor mid-event | The same, for the durable waits; actor and connector calls end at their deadlines, connector calls refused from then on with `unavailable("not held")` as today |
| A `peer-held` witness stops answering with waits pending | The waits fall back to the bucket, as the synchronous call does (ADR 0046); their order is kept |
| The handler returns with calls pending | The instance is discarded, counted and logged; each pending call ends by the table in [section 5](#5-one-event-at-a-time-no-re-entrancy-nothing-after-the-event) |
| The event's deadline, a CPU cut or a trap | The same as above, and the client gets what a cut event gives today |
| A 17th actor call, a 5th call on one binding, a 9th connector call | `failed("too many calls: ...")`, or `unavailable("too many calls in this event")`; nothing sent |
| Request bodies in flight past 16 MB | That call is `too-large`, not sent |
| Two siblings call each other | Both reach `timeout` at their deadline (ADR 0025) |
| A call names the caller or its chain | `reentrant`, at once |
| `delete-self-durable` with a durable wait pending | `not-allowed`, nothing changed |
| A `flush` or a non-`COMMIT` `exec-durable` while any task holds a transaction | `not-allowed`, as today |
| The guest cancels a pending call | Handled as an abandonment ([section 7](#7-deadlines-cancellation-and-the-cpu-budget)); the bounds are released |
| A node is killed with calls pending | As today for each kind: committed but unacknowledged writes may be lost in a strict class; callees run on; connector calls have unknown outcomes |
| A component imports both `0.2.0` and `0.3.0` | Refused at deploy, naming both |
| A 0.2 component imports `0.3.0` | Refused at deploy and at `serve`, with the message of [section 9](#9-mixed-versions-the-word-the-floor-and-the-deployer) |
| A live node lacks `actor-async`, or the floor is below the release | The deploy, rollback or restore is refused, naming the nodes or the floor |
| The kill switch ships | Those nodes stop announcing the words; the app is not ready there until rolled back |

## Consequences

- A 0.3 guest can wait on several durable writes, actor calls and
  connector calls at once inside one event. An event that writes three
  rows durably pays about one durable wait instead of three, and a
  fan-out needs no batch.
- Built components, 0.2 or 0.3, and every SDK not yet ported see no
  change. The host binds the shared interfaces under two version names.
- Unknown outcomes become reachable in one more way: a guest that
  returns before awaiting. They were reachable already through cuts and
  node failures; the metric of discarded instances makes this one
  visible.
- The deploy check moves from a list of known imports to refusing what
  it does not know, which also protects later package versions.

## Alternatives

- **Make the existing functions `async` in `0.2.0`.** Every built
  component and every SDK would see the change, and ADR 0048 already
  refused it.
- **Add the asynchronous interfaces to `0.2.0` without changing its
  version.** A published version would change content; and every SDK
  copy of `actor.wit` would carry `async func`, which some binding
  generators may not parse, for languages that cannot call it.
- **Make `exec-durable`, `flush` and `call` themselves `async` in
  `0.3.0`**, with no `-async` interfaces. Every guest of `0.3.0` would
  then await every durable write, and the deploy check could not tell a
  guest that uses the new waits from one that does not.
- **A separate package (`wasmkeep:actor-async`).** It would `use` the
  types of `wasmkeep:actor@0.2.0` across packages, and split the
  actor's interface over two packages for good. A version of the one
  package keeps ADR 0048's rule that there is one actor package.
- **Start and poll for 0.2 guests** (a handle per pending call). ADR
  0025 refused it: a resource with a lifetime that can outlive the
  event, and SDK work in every language for what 0.3 gives natively.
  `call-many` remains the 0.2 answer for fan-out.
- **Run the statement asynchronously too.** The actor has one SQLite
  connection; overlapping statements would need a second connection or
  a queue, and would make the commit order differ from the call order.
  The statement is fast and local; the wait is what is slow.
- **No per-event bound on connector calls**, relying on `pool − 1`. One
  event could then hold its class's share of a binding for its whole
  wall.
- **Let a pending call finish after the event**, and give its answer to
  nobody. That is work outliving its event, which ADR 0048, section 4
  refuses; the table of section 5 says what each call leaves instead.

## Not decided here

- Asynchronous `delete-self-durable`, `blobs` with 0.3 streams, and
  streamed bodies for calls between actors.
- Streamed rows from a connector.
- The front's asynchronous calls (with its 0.3 linker).
- A per-event bound on buffered connector answers, unless the build's
  measurement asks for one ([section 6](#6-several-connector-calls-in-one-event)).
- Moving SDK patterns to the new calls.

## Tests

To build with it, each named in the pull request:

- **Commit order.** A 0.3 guest makes 8 `exec-durable` calls from 8
  tasks; the answers arrive in commit order, and a `query` after the
  first call sees its row. With a fault that delays the third upload,
  no later call is answered before the third.
- **`internal` for all.** Replication stopped with 4 waits pending: all
  four are `internal` at once, the rows stay committed, the next event
  restores from the bucket. The same for a lost hold.
- **`peer-held`.** In a `peer-held` class, concurrent durable writes are
  acknowledged by the witness in order; the witness stopped mid-way,
  the rest wait for the bucket. A case in `sim/` for a takeover with
  durable waits pending: no write answered `ok` is lost (this is
  replication, so the project's rule asks for a simulation).
- **Flush.** `flush` started while an `exec-durable` waits answers after
  it.
- **Transactions.** `flush` and a non-`COMMIT` `exec-durable` refused
  while another task holds a transaction; `delete-self-durable` refused
  while a durable wait is pending.
- **Actor calls.** 16 concurrent calls answered; the 17th
  `failed("too many calls: ...")`; `reentrant` for the caller and its
  chain; two siblings calling each other end in `timeout`; bodies in
  flight past 16 MB are `too-large`; a call started after the call
  deadline is `timeout` at once.
- **Connector calls.** 4 per binding and 8 per event in flight, the next
  `unavailable`; the class's `pool − 1` still holds with many actors
  fanning out; a cancelled call sends the cancel and releases its slot
  after "closing".
- **After the event.** A handler that returns with each kind of call
  pending: the instance is discarded and counted; the durable write is
  in the bucket afterwards; the callee's event completed; the connector
  call was cancelled. The same at a deadline cut.
- **CPU.** A handler waiting on 8 calls for 2 s with a 50 ms budget is
  not cut; a busy task beside them is.
- **The gate.** Deploy refused beside a node without `actor-async`, with
  the floor below the release, for a 0.2 component importing `0.3.0`,
  for a component importing both versions; `serve` exits on the 0.2
  case; a rollback and a whole-app restore pass the same check; the kill
  switch withdraws the words.
- **The deployer.** A deployer of the release that ships the
  experimental 0.3 world refuses an import of an unknown `wasmkeep:*`
  version in a given component, a kept one, a rollback and a whole-app
  restore, with every live node announcing every word it knows (a test
  in that release, since this record makes it a precondition).
- **`peer-held` recovery.** Replication stopped after the first of
  three concurrent durable writes was answered `ok` by the witness: the
  next event resolves the witness's tail first, and that write is there.
- **`call-many` admission.** With 15 asynchronous calls pending, a
  batch of two fails both entries and starts neither.
- **Mixed versions.** A case in `scripts/mixed-version.sh`: old and new
  nodes, a deploy importing `0.3.0` refused until the finalize, then
  accepted with every node opted in.
- **No change for the rest.** The 0.2 examples and a 0.3 component on
  `0.2.0` pass unchanged; the 0.2 benchmark rows are not worse.

## Soak cell

After the tag of the release that builds it, on a cluster of three
nodes all opted in, beside the usual load:

- A Rust 0.3 class whose request writes 4 rows with `exec-durable`
  from 4 tasks and calls 8 actors with `actors-async.call`, one in a
  `peer-held` class; 20 node kills under that load.
- Reported: acknowledged writes lost (0 expected); instances discarded
  for pending work (0 expected for this guest, which awaits everything);
  calls refused by the per-event bounds; the event's p99 against the
  same work done with sequential calls and with `call-many`; and the
  0.2 app's delivery p99 and CPU, which must not be worse than the last
  release's.
