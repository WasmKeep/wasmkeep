# 0048. WASI 0.3 beside 0.2

- Status: proposed (2026-11-30), amended (2026-12-05), not built. Not
  ready for `0.12` ([section 12](#12-the-answer-on-2026-11-30)). An
  experimental world, opted into per node, is planned for `0.13`
  ([amendment of 2026-12-05](#amendment-of-2026-12-05-an-experimental-world-before-wasmtime-calls-it-ready)).
- Milestone: `0.11.0` for this record and the trial behind it; `0.13.0`
  for the experimental world; the world without "experimental" not
  before a milestone whose readiness check passes
  ([section 11](#11-the-readiness-rule)). The
  [roadmap](../../ROADMAP.md) says which.
- Follows: [ADR 0001](0001-wasi-0.2-and-plain-cargo-for-guests.md)
  (WASI 0.2, "0.3 is revisited"),
  [ADR 0023](0023-the-front.md) (the front),
  [ADR 0025](0025-calling-several-actors-at-once.md) (`reentrant`,
  `call-many`, "async calls: not decided here"),
  [ADR 0032](0032-external-databases-and-brokers.md) (section 14,
  `wasi:sockets` later) and
  [ADR 0043](0043-rolling-upgrades.md) (capability words and gates).
- Amends: [ADR 0001](0001-wasi-0.2-and-plain-cargo-for-guests.md)
  ("A later move to 0.3 is a breaking change for guests"): there is no
  move. Both worlds stay.

## Context

WasmKeep runs WASI 0.2 components. A guest's HTTP handler is a
synchronous export, and the host is asynchronous around it: one event at
a time per actor, the guest blocked in one host call at a time (ADR
0001). WASI 0.3 gives the component model asynchronous functions,
streams and futures. A guest built for it can wait on several things at
once and write a response body after its handler has returned.

Two things were open: whether 0.3 replaces 0.2 or joins it, and whether
Wasmtime's 0.3 support can be depended on. This record settles the
first, and states a rule for the second that is checked again at the
start of each milestone.

A trial was run on a branch that is not merged, on the pinned Wasmtime
(50.0.3): the 0.3 support turned on, a second linker chosen by a
component's imports, and a Rust counter built for 0.3 served through it.
Statements below marked *(measured)* were seen in that trial, *(read)*
were read in Wasmtime 50.0.3's source, and *(not verified)* were
neither.

What the trial found:

- **It works.** 100 concurrent POSTs to one counter actor built for 0.3
  answered exactly 1 to 100, and a 0.2 counter was served by the same
  process *(measured)*. The 0.2 and 0.3 interfaces link side by side in
  one linker, and the pin did not have to move.
- **A suspended task is not charged to the CPU budget.** With a budget
  of 50 ms, a handler that waited 500 ms on a 0.3 clock answered after
  0.5 s *(measured)*. A busy loop in the same handler was stopped at
  50 ms, and a handler waiting 120 s was cut at the 30 s wall
  *(measured)*.
- **A task that outlives its response is frozen between events.** The
  host drives a store only during an event. A task the guest left
  waiting ran during the next event of that actor, whatever that event
  was, and its write landed there *(measured)*. If the actor hibernated
  first, the task was lost and nothing was logged *(measured)*.
- **A plain `wasmkeep:actor` import blocks the whole instance.** The
  guest bindings lower a function that is not `async` in WIT as a
  synchronous call, and the host function holds the store until it
  returns *(read)*. No other task of the instance runs meanwhile.
- **Wasmtime does not call it ready.** The `p3` modules of
  `wasmtime-wasi` and `wasmtime-wasi-http` are headed "Experimental,
  unstable and incomplete" in 50.0.3 and in 51.0.0, and say that fixes
  limited to them get no patch release *(read)*.

What must not change: an actor runs one event at a time, in arrival
order; a component built today keeps running, unchanged.

## Decision

### 1. Both worlds, chosen by a component's imports

- **0.2 stays, and 0.3 is added beside it.** A node links the 0.3
  interfaces for a component that imports or exports any
  `wasi:*@0.3.*`, and the 0.2 ones for the rest. The choice is made per
  class when the component is loaded, from the component alone: there is
  no setting, in the project file or on the node. (Since the
  [amendment of 2026-12-05](#amendment-of-2026-12-05-an-experimental-world-before-wasmtime-calls-it-ready), a node offers the 0.3 linker only when
  its operator opts in. The choice between the two linkers is still made
  from the component alone.)
- **Nothing changes for a component built for 0.2**: no rebuild, no
  flag, no deprecation. 0.2 is supported for all of `0.x`. Dropping it
  inside `1.x` would break every component built for it, so the record
  that `1.0` needs is to say that it is not dropped there either.
- **A 0.3 component may still import 0.2 interfaces.** Rust's standard
  library on `wasm32-wasip2` imports `wasi:cli@0.2`, and `blobs` uses
  `wasi:io@0.2` streams, so the trial's 0.3 counter imported both
  versions *(measured)*. The 0.3 linker therefore provides the 0.2
  interfaces too.
- **The cost is kept on the WASI side.** Two linkers, two sets of host
  bindings for `wasi:http` and `wasi:cli`, and the shared tests run on
  both worlds. `wasmkeep:actor` is one package for both
  ([section 6](#6-wasmkeepactor-one-package-and-its-imports-block)).
- **One engine.** Turning on the component model's asynchronous support
  changes the engine the 0.2 actors run on as well *(read)*. The
  benchmark rows for 0.2 are measured again on that engine before a
  release ships it, and a regression there blocks the release.

### 2. One event at a time

An asynchronous export does not make an actor concurrent.

- The host starts an actor's next event only when the last one has
  ended ([section 4](#4-work-that-outlives-its-event) says when that
  is). Events are taken in arrival order, as today.
- Inside one event, a 0.3 guest may run several tasks. They are the
  guest's own business: they share the event's deadline and its CPU
  budget, and none of them is an event.
- This is the only mode in the first build. It is not an option per
  class. An actor that interleaves events would need answers this
  record does not give (which event a write belongs to, what a durable
  write waits for), and nothing here prepares one.

### 3. Re-entrancy: none

ADR 0025's answer stays. A call to an actor already waiting in the
chain fails with `reentrant`, at once, in both worlds. That a 0.3 guest
is suspended in a call, and could in principle take another event
meanwhile, changes nothing: section 2 says it does not take one.

### 4. Work that outlives its event

**Not allowed. Work still pending when the event ends is cancelled, and
never resumes.**

- **When an event ends.** For the HTTP handler: when the response is
  complete, that is, the export has returned and the body the guest
  handed over has ended, or at the event's deadline
  ([section 5](#5-the-deadline-and-the-cpu-budget)) if that comes
  first. The export's return alone is not the end: a 0.3 guest writes
  its body after `handle` returns, from a task of its own, as the
  trial's counter does. That task is part of the event. For the other
  exports (`on-init`, `on-alarm`, the WebSocket hooks), which stay
  synchronous: when the export returns.
- **Why.** Hibernation, the CPU budget and "one event at a time" all
  assume that nothing of an actor runs between its events. A task left
  behind today breaks each of them without a word: it is charged to a
  later event, writes under it, or disappears at hibernation.
- **How the host enforces it.** Three facts decide the mechanism: the
  store is driven only inside an event *(measured)*; dropping the
  host's side of a call does not cancel the guest's task *(read)*; and
  a guest cannot be trusted to end its own tasks. So:
  1. At the event's end the host stops driving the store. Nothing of
     the guest runs after that point.
  2. If guest work is still pending then, the host **discards the
     instance**: the store is dropped, as after a CPU cut, less the
     error, since the response has already gone out. Dropping the store
     is the one cancellation a guest cannot refuse.
  3. The actor's next event starts on a fresh instance. What the event
     committed to the database stays. What the instance held in memory
     is lost, as at any hibernation.
  4. It is counted (a metric per class) and logged with the class and
     the actor, so it is never silent.
- **The idle sweep needs no new rule.** An instance that reaches
  hibernation has, by the above, no pending task.
- **What the guest sees.** No cancellation is delivered and no
  destructor runs: the task simply never continues. A guest that wants
  work done after its response sets an alarm or calls an actor, as a
  0.2 guest does.
- **A precondition of the build** *(not verified)*: the host must be
  able to ask whether a store still has pending guest work when an
  event ends. Wasmtime 50.0.3 documents a `task_exit` option of its
  bindings generator for this, but the option is not in its source, and
  the one accessor found is hidden and meant for tests *(read)*. The
  build uses a supported way if the pinned line has one. If it has
  none, the first build discards the instance of a 0.3 class after
  every event: correct, at the price of one instantiation per event
  and of whatever the instance kept in memory between events.
  It never ships the frozen behaviour the trial measured.

### 5. The deadline and the CPU budget

- **The deadline is the event's wall**, 30 s by default, as for 0.2. It
  covers the whole event: the handler, every task, and the body. At the
  deadline the event is cut as today: the instance is discarded, which
  cancels every task of it, and the cut is counted under the reason
  `wall`. The first build delivers no cooperative cancellation to the
  guest before the cut.
- **A suspended task is not charged to the CPU budget.** The budget
  counts the thread's CPU time while guest code runs. A task waiting on
  a clock, a stream or a call is in host time *(measured, and read: the
  asynchronous builtins are bracketed like host calls)*. This is the
  rule a 0.2 guest already lives under while it blocks in a host call,
  so it is kept, not changed.
- **The budget is per event, for all its tasks together.** Guest CPU in
  any task of the event counts against the one budget
  (`--cpu-budget-ms`), and exceeding it discards the instance, as
  today *(measured for the handler's own task)*.
- **Waiting is bounded by the wall, not by the budget.** A task that
  never resumes costs no CPU and is cut at the deadline *(measured)*.
- Because of section 4, no task's CPU is ever charged to an event that
  did not start it.

### 6. `wasmkeep:actor`: one package, and its imports block

- **`wasmkeep:actor@0.2.0` is the same package in both worlds.** Its
  imports and exports stay as they are. Only the WASI side differs: the
  HTTP handler export (`wasi:http/handler@0.3.0` in place of 0.2's
  `incoming-handler`), `wasi:cli`, and outbound `wasi:http`.
- **A plain import called from a 0.3 guest blocks the instance** for
  the length of the call: the calling task, and every other task of the
  instance. This is accepted in the first build. With one event at a
  time it costs little: the handler's own task is usually the only one
  running, and it is what a 0.2 guest does. It matters only for tasks a
  guest starts inside an event, which cannot overlap a `storage` or
  `actors` call.
- **Several actor calls at once stay `calls.call-many`** (ADR 0025), in
  both worlds.
- **Non-blocking calls need a new package version.** A function is
  lowered asynchronously only if it is `async func` in the WIT, and the
  host must then bind it in Wasmtime's concurrent mode, which means
  rewriting each host function concerned *(read)*. That is a later,
  additive version of `wasmkeep:actor`, for the slow imports first
  (`storage.exec-durable`, `actors.call`, `storage.flush`), designed
  after the 0.3 world is built and linked only for 0.3 components. The
  0.2.0 functions stay beside it. It is what ADR 0025 left open as
  "async calls".
- `wasmkeep:connect` (ADR 0032) uses plain value types only, so it too
  links unchanged in both worlds, under the same blocking rule.

### 7. Outbound HTTP

Outbound `wasi:http` of 0.3 goes through the same egress check as
0.2's: the same policy, the same resolve, check, then connect, the same
limits and the same metrics. There is one check and two bindings that
call it. A request a 0.2 guest would be refused is refused for a 0.3
guest.

### 8. Sockets

`wasi:sockets@0.3` is not provided. A component that imports it is
refused at deploy, with a message naming the import. ADR 0032, section
14 stands: sockets may come later, per class and behind an explicit
grant, and not before the 0.3 world is in use.

The trial linked the whole of Wasmtime's 0.3 set, sockets included; the
build does not. It links the 0.3 interfaces one by one, and only those
whose 0.2 counterpart a guest can use today. (The 0.2 world links
`wasi:sockets` and `wasi:filesystem` inert, because some toolchains
import them whether used or not. Whether a 0.3 toolchain forces the
same is seen per language, when its SDK is ported, and an inert link is
then a decision of that port.)

### 9. The front

The same rule applies to a front: the linker is chosen by the
component's imports, and a front built for 0.2 is untouched. A front
instance serves one request and is dropped (ADR 0023), so section 4
holds by construction: nothing of a front outlives its response.

The first build is for actor classes only. Until the front's 0.3 linker
is built, a front that imports 0.3 interfaces is refused at deploy.

### 10. Mixed versions

- **A capability word, `wasi3`.** A node announces it once it can link
  a 0.3 component. A deploy with a 0.3 component is refused while a
  live node of the app does not announce it: such a node could not link
  the component and would stay not ready on the version (ADR 0043's
  rule for anything an older node would refuse). The same check covers
  a rollback that brings such a component back.
- No bucket format changes. A component is stored as it is today.

### 11. The readiness rule

The 0.3 world is built in a milestone only if both hold at that
milestone's start. (Since the
[amendment of 2026-12-05](#amendment-of-2026-12-05-an-experimental-world-before-wasmtime-calls-it-ready), this is the bar for shipping it without
"experimental". An experimental world, off by default, may ship before.)

1. In the Wasmtime release line the milestone would pin, the `p3`
   module of `wasmtime-wasi` and of `wasmtime-wasi-http`
   (`src/p3/mod.rs`) no longer says it is experimental, unstable or
   incomplete, and no longer excludes its fixes from patch releases.
2. A Rust counter built for 0.3 serves 100 concurrent requests through
   the second linker and answers 1 to 100.

**The rule is checked again at the start of each milestone**, on the
newest Wasmtime line, until it passes. The first condition is a reading
of two files. The second passed on 2026-11-30 and is run again on the
line that passes the first.

Why the first condition and not our own judgement: the linker is the
sandbox's surface, and a node runs code its operator did not write. A
module whose security fixes may wait for the next major release is not
one to put in front of that code. The notes of 51.0.0 list two
advisories on 0.3 paths (GHSA-xrvr-8678-5wp8 and GHSA-5m8g-xhq4-4h93);
the notes of 50.0.3 list neither.

### 12. The answer on 2026-11-30

| Condition | Wasmtime 50.0.3 (pinned) | Wasmtime 51.0.0 (newest) |
|---|---|---|
| 1. The `p3` header is gone | No | No |
| 2. The counter serves 1 to 100 | Yes | Not run |

The engineering half works on the pinned line. Only Wasmtime's own
statement blocks, and a pin bump to 51.0.0 would not change it.

**Checked again for 0.15.0 (2026-12-12), against Wasmtime 51.0.1, the
newest release:** condition 1 still fails (both `p3` modules still say
"experimental, unstable and incomplete"); condition 2 passes (the counter
test answers 1 to 100). The world stays experimental, behind the opt-in,
in 0.15. 0.15 itself stays on Wasmtime 50.0.4; the bump to 51 is planned
for 0.16 (#614).

#546 is answered: only the callback form of the asynchronous ABI is
enabled and a stackful lift is refused, so a 0.3 actor holds one fiber
stack during an event, as a 0.2 actor does, and the stack pool sized to
the instance pool is enough. The server's `a_0_3_actor_holds_one_fiber_stack`
and the runtime's `a_stackful_async_lift_is_refused_on_an_opted_in_engine`
hold it.

### Re-check for 0.16.0 (2026-12-16), on Wasmtime 51.0.1

0.16.0 keeps the 50.0.4 pin. Wasmtime 51.0.1 was measured against it and
held for 0.17, which moves to 52. The 0.3 conditions were read again on
51.0.1 all the same:

| Condition | Wasmtime 51.0.1 |
|---|---|
| 1. The `p3` header is gone | No |
| 2. The counter serves 1 to 100 | Yes |

Condition 1 still fails: `src/p3/mod.rs` of `wasmtime-wasi` and of
`wasmtime-wasi-http` 51.0.1 still open with "experimental, unstable and
incomplete", "not ready for production use", and "bug and security fixes
limited to wasip3 will not be given patch releases". Condition 2 passes:
the server's `a_0_3_counter_serves_beside_a_0_2_one_one_event_at_a_time`
answers 1 to 100 on 51.0.1, and the other `wasi3` tests pass. The world
stays experimental, behind the opt-in, in 0.16, and nothing a 0.3 actor
does changes.

Section 4's precondition (asking a store whether guest work is pending)
is read again, and is unchanged from 50.0.4:

- **No supported query.** `Store::assert_concurrent_state_empty` and
  `concurrent_state_table_size` are still `#[doc(hidden)]`, "only
  intended for use in Wasmtime's own testing". `pending_is_empty` sits
  on a type of a crate-private module, out of the public API.
- **`task_exit`** is still mentioned only in `bindgen!`'s documentation;
  the 51.0.1 macro crates do not implement it.
- **`task-group-hook`** (`TaskGroupHook::handle_finish`,
  `Store::task_group_hook`) is public, behind its own cargo feature, and
  its source is the same in 50.0.4 and 51.0.1, including the note that a
  future `thread.set-task` intrinsic will change what a group covers. It
  stays the candidate route (#615); taking it is a change of its own, so
  0.16 still discards a 0.3 instance after every event.

### Detecting unfinished calls on Wasmtime 50.0.5 (#615)

The pin in `Cargo.lock` supports section 4 through notifications. In
`~/.cargo/registry/src/*/wasmtime-50.0.5/src/runtime/component/`:

- `concurrent/task_group_hook.rs:73-103` exposes `Store::task_group_hook`
  and `StoreContextMut::task_group_hook` with the `task-group-hook` feature.
  Count `TaskGroupHook::handle_start` and subtract
  `TaskGroupHook::handle_finish` per store. The latter includes transitive
  subtasks and outstanding guest handles. `handle_enter` and `handle_exit`
  describe scheduling only. Poisoning also finishes groups, so a trap
  still forces discard. Revisit coverage if Wasmtime adds `thread.set-task`.
- `concurrent.rs:1053-1114` has hidden test helpers
  `Store::assert_concurrent_state_empty` and
  `Store::concurrent_state_table_size` and their `StoreContextMut` forms.
  `ConcurrentInstanceState::pending_is_empty` (line 5661) is internal
  (`mod.rs:107`). The `task_exit` example in `mod.rs:372-382` has no
  implementation in the pinned component macro or WIT binding generator.

In `crates/wasmkeep-server/src/actor/state.rs`, both the successful
`ActorState::prepare` path after init and `ActorState::finish` previously
discarded every 0.3 instance. Check the count at those boundaries. For
HTTP this is after `wasi3::serve` has collected the body. Never drive the
store further to wait for a group.

An idle store can still hold a cached worker fiber (`concurrent.rs:5768`).
That fiber is available for reuse and does not indicate pending guest work.
The stack pool already reserves one stack per resident instance. The hook
feature is compiled across the engine, so remeasure the 0.2 rows before
release as required by section 1.

## Toolchains

Which toolchains build a 0.3 component today. The probe is a world with
`export handle: async func(x: string) -> string`: the asynchronous
lift, the core of the 0.3 ABI. "Yes" means that export builds. It does
not mean the language's SDK has a 0.3 world: each SDK still needs its
`wasi:http@0.3` glue. Read on 2026-11-30.

| Language | Tool and version | Builds a 0.3 component | Evidence |
|---|---|---|---|
| Rust | wit-bindgen 0.63.0, Rust 1.99.1, `wasm32-wasip2` | **Yes** | The trial's counter, served through the 0.3 linker |
| JavaScript (QuickJS) | componentize-qjs 0.5.0 | **Yes** | Built; exports `handle: async func`. Its asynchronous runtime is the default. Its WASI imports stay 0.2 |
| JavaScript (StarlingMonkey) | jco 1.41.0 with componentize-js 0.23.0 | **No** | `jco componentize` stops with "not yet implemented"; its README says imports "can only be synchronous" |
| Python | componentize-py 0.25.1 | **Yes** | Built; generates `async def handle` and exports `handle: async func`. 19.6 MB |
| C | wit-bindgen 0.63.0 (c), clang 23.1.5, wasm-tools 1.261.0 | **Yes** | Built with the callback ABI; `wasm-tools validate` passes |
| Zig | Zig 0.17.1 over wit-bindgen c 0.63.0 | **Yes** | Built; exports `handle: async func` |
| D | wit-bindgen 0.63.0 (d), LDC 1.43.0 | **No** | The generator stops with "not yet implemented" on an asynchronous export |
| MoonBit | wit-bindgen 0.63.0 (moonbit) | **No (unproven)** | The generator emits an asynchronous `handle`; the build was not completed, and no published statement says a 0.3 component builds |
| Go (TinyGo) | TinyGo 0.43.0, wit-bindgen-go 0.7.0 | **No** | wit-bindgen-go does not parse `async func` |
| Go (standard) | componentize-go 0.5.1 | **No (unproven)** | Not tried. Its README on main describes WASI 0.3 support; the 0.5.1 release notes do not |
| C# | componentize-dotnet 0.8.0-preview | **No** | Its README describes WASI 0.2 only, and it bundles an older wit-bindgen |

Rust is first. The other SDKs follow one by one, each when its tool
builds a 0.3 component, and the table is read again then
([tiers](../languages.md)). No language loses its 0.2 SDK.

## Consequences

- A component built for 0.2 runs unchanged for all of `0.x`. A team
  moves a class to 0.3 when its language allows, or never.
- A 0.3 guest gains waiting on several things inside one event, and a
  response body written after the handler returns. It does not gain
  work in the background, nor concurrent events on one actor.
- A guest that leaves a task behind pays for it: its instance is
  discarded and the next event starts cold. The metric says so.
- A 0.3 guest's tasks do not overlap a `wasmkeep:actor` call until a
  later package version adds asynchronous functions.
- The host carries two linkers and two sets of WASI bindings for as
  long as both worlds are supported, and the shared tests run on both.
- 0.2 actors run on an engine with asynchronous support turned on, and
  are measured again on it.

## Alternatives

- **Move to 0.3 and drop 0.2** (what ADR 0001 expected). Breaks every
  built component, and only five of the eleven toolchains above build
  a 0.3 component today.
- **Wait until every toolchain is ready.** Rust guests would wait on
  the slowest language for no gain to it.
- **Let tasks outlive the event, and refuse to hibernate while one is
  pending.** It needs the same question asked of the store, keeps an
  instance resident for as long as a guest likes, and has to say which
  event a late write belongs to and who pays for its CPU. An alarm
  already does this job with a durable record.
- **Keep the frozen task and run it in the next event** (what happens
  with no rule). A write lands under an unrelated event, at a time the
  guest does not choose, or never.
- **Interleave events while a task is suspended.** That is another
  actor model; section 2.
- **Mark the existing imports `async` in place.** A change to
  `wasmkeep:actor@0.2.0` that every built component and every SDK
  would see; a new version costs a built component nothing.
- **Build on our own judgement of Wasmtime's 0.3 support**, since the
  trial worked. Rejected as the default: the trial shows that it runs,
  not that its fixes will reach a pinned line. The
  [amendment of 2026-12-05](#amendment-of-2026-12-05-an-experimental-world-before-wasmtime-calls-it-ready) allows it only as an operator's opt-in,
  off by default, for code the operator trusts: the operator then takes
  the risk of a late fix knowingly, and a kill switch bounds it.

## Not decided here

- The asynchronous version of `wasmkeep:actor`: its functions, streamed
  bodies, and cancelling one call.
- Cooperative cancellation before a cut, and whether a guest is told
  that a task of its was dropped.
- WebSockets for 0.3 classes: the hooks stay synchronous exports; what
  a 0.3 guest may await inside one is for the build to show.
- Streaming a response body to the client while the guest writes it.
  The trial buffered it.
- The front's 0.3 linker, and when it is built.
- A per-class grant of `wasi:sockets` (ADR 0032, section 14).
- Which Wasmtime line is pinned when the rule passes, and what that
  bump moves.

## Not ready for 0.12

Wasmtime's `p3` modules are still "experimental, unstable and
incomplete" in 50.0.3 and in 51.0.0. The first condition of the
readiness rule fails, so the 0.3 world is not built in `0.12.0`. The
check is made again at the start of `0.13.0`, and of each milestone
after it, until it passes. Until then: **not ready for 0.12.**

The [amendment of 2026-12-05](#amendment-of-2026-12-05-an-experimental-world-before-wasmtime-calls-it-ready) plans an experimental world, off by
default, for `0.13.0`. The readiness rule still decides when it stops
being experimental.

## Amendment of 2026-12-05: an experimental world before Wasmtime calls it ready

On 2026-11-30 the second condition of the readiness rule passed on the
pinned line, and only the first failed: Wasmtime's own header on its
`p3` modules (section 12). The rule's reason stands. The linker is the
sandbox's surface, and Wasmtime says fixes limited to `p3` get no patch
release *(read)*, so a security fix could wait for the next major
release, while WasmKeep pins one Wasmtime version per milestone.

What changes: **WasmKeep may ship the 0.3 world as experimental before
Wasmtime calls `p3` ready.** The operator of each node decides whether
to take that risk, under the rules below. The experimental world is
planned for `0.13.0`.

### 1. Off by default, opted into per node

- **The opt-in.** `serve --experimental-wasi-0-3`, or
  `experimental-wasi-0-3 = true` under `[process]` in the node file. Like
  `placement`, it applies to every app of the process. Both names are a
  proposal; the build may change them, and the docs then follow.
- **A node without it refuses a component that imports or exports any
  `wasi:*@0.3.*`**, with an error that names the import and the flag:
  the component needs WASI 0.3, which this node runs only with
  `--experimental-wasi-0-3`. `serve` given such a component at start
  exits with that error.
- **Nothing changes for a component built for 0.2**, with or without
  the opt-in: the same linker, the same behaviour. Section 1's "one
  engine" is the open point here *(not verified)*: if turning on the
  component model's asynchronous support changes the engine for every
  actor, either it is turned on only with the opt-in, or it is turned on
  for every node and the 0.2 benchmark rows are measured again before
  `0.13.0` ships, as section 1 already requires. The build says which.

### 2. Documented as experimental

The operator's documentation and the flag's help say it plainly: the
experimental world is for code the operator trusts. Wasmtime says its
0.3 paths are experimental, unstable and incomplete, and fixes to them
may come only in a new Wasmtime major release *(read)*. A node that
runs code from others should not opt in.

### 3. The kill switch

If a security advisory lands on a path only the 0.3 world uses, and its
fix is not in the pinned Wasmtime line:

1. **First, a patch release turns the opt-in off.** A node of that patch
   refuses every 0.3 component, with an error that cites the advisory,
   whatever its configuration says. It moves nothing under 0.2 actors,
   so it can ship at once.
2. **Then, if the maintainers decide so, the fixed Wasmtime major is
   taken out of cycle**, as a security exception to the rule of one
   Wasmtime version per milestone. This is the rule's one exception. The
   new pin carries section 1's measurement of the 0.2 rows like any
   other bump, and the opt-in comes back with it.

The maintainers decide, case by case, whether an advisory falls under
this section and whether the out-of-cycle bump follows. What it costs:
nodes of the patch refuse the 0.3 component and stop announcing `wasi3`
(section 10), so an app whose deployed version holds one is not ready on
them until it is rolled back, or deployed again without it.

### 4. The engineering rules stay

Sections 2 to 10 apply unchanged: one event at a time, no re-entrancy,
no work that outlives its event, the deadline and the CPU budget, the
imports block, outbound HTTP through the same egress check, no
`wasi:sockets@0.3`, the front refused until its 0.3 linker is built,
and the capability word. "Experimental" is about Wasmtime's support,
not about WasmKeep's own rules. It relaxes none of them.

### 5. The readiness rule stays, for dropping "experimental"

Section 11 is now the bar for making the 0.3 world stable or on by
default. Its second condition is run again on the Wasmtime line pinned
by the milestone that builds the experimental world, before that
milestone ships. Whether the two advisories the notes of 51.0.0 list on
0.3 paths (section 11) touch that line is read at the same time
*(not verified)*. If one does and the line has no fix, the experimental
world does not ship on it.

### 6. Mixed versions and mixed opt-ins

**A deploy with a 0.3 component is refused while a live node of the app
does not announce `wasi3`.** This is section 10's rule, with one change:
a node announces `wasi3` only when it can link a 0.3 component and its
operator opted in. A capability a node's configuration can withhold is
a case ADR 0043 already names, as `place` is withheld by
`--no-placement` (ADR 0041, section 9).

Why refuse the deploy, rather than keep 0.3 classes off the nodes
without the opt-in: deploys are already refused on live words today
(`check_imports` refuses a component importing a `storage` function a
live node lacks *(read)*), while nothing in placement keeps a class off
a node. Placement only chooses among nodes that announce `place`, and a
node wakes the actors it receives without it. Keeping a class off some
nodes would be a new placement rule, and is not decided here.

So in a cluster, every node of the app opts in, or no 0.3 component is
deployed. A node that starts without the opt-in while the deployed
version holds a 0.3 component cannot link it: it is not ready on the
version, or `serve` exits at start, as ADR 0043's table says for a
component a node cannot link. Its error names the flag. That `wasi3` is
withheld this way is the design; the word and its gate are not built
*(not verified)*.

### What this amendment does not change

The build is still Rust first and actor classes only (section 9 and
Toolchains). It does not decide the asynchronous version of
`wasmkeep:actor`, nor anything else under "Not decided here".
