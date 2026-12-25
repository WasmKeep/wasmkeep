# 0052. Asynchronous variants of `wasmkeep:actor`

- Status: proposed (2026-12-10). **The interfaces are not built.** Two rules of it are:
  the check of imports in [section 9](#9-what-is-built-already), and one call at a time on
  an open PostgreSQL transaction. The full design, with its failure cases and tests, is in
  Git, in this file at the tag `v0.19.0`. Read it before you build.
- Milestone: none. See "After that" in the [roadmap](../../ROADMAP.md#after-that).
- Follows: [ADR 0025](0025-calling-several-actors-at-once.md) (`call-many`),
  [ADR 0032](0032-external-databases-and-brokers.md) (connectors),
  [ADR 0043](0043-rolling-upgrades.md) (gates),
  [ADR 0046](0046-a-write-acknowledged-once-another-node-holds-it.md) (`peer-held`) and
  [ADR 0048](0048-wasi-0-3-beside-0-2.md) (WASI 0.3)

## Context

A component built for WASI 0.3 can run several tasks inside one event. But a plain
`wasmkeep:actor` import blocks the whole instance while it waits. So such a component can
wait for two HTTP requests at once, but not for two durable writes, two calls to other
actors, or two database queries.

What must not change: an actor runs one event at a time, nothing of it runs between
events, and every component built today keeps running.

## The proposal

- **A new package version, `wasmkeep:actor@0.3.0`,** for 0.3 components only: all of
  `0.2.0` word for word, and two more interfaces. `storage-async` has `exec-durable` and
  `flush`. `actors-async` has `call`. `0.2.0` stays in both worlds. A component imports one
  version, not both.
- **Only the wait is asynchronous.** A statement runs when the call is made, on the actor's
  one connection. So writes commit in the order of the calls.
- **Answers come in commit order.** An `ok` for the third write means that the first two are
  durable. If replication stops, every pending wait gets `internal` at once.
- **A transaction belongs to the connection,** not to a task. A `flush`, or a durable write
  other than `COMMIT`, is refused while any task has one open. `delete-self-durable` is
  refused while a durable wait is pending.
- **At most 16 calls to actors wait at once** in an event, those of a `call-many` counted. A
  batch is admitted whole or not at all. Bodies on their way are at most 16 MB each way.
- **Connectors** get asynchronous siblings in their own package: at most 4 calls for each
  binding and 8 for each event, so that one event cannot take its class's whole pool.
- **Nothing outlives the event.** What is still pending when it ends is dropped, with a
  fixed outcome:

| Pending | What is true afterwards |
|---|---|
| A durable write | It is committed, and uploads as any write |
| `flush` | Nothing changes |
| A call to an actor | That actor's event runs to its end |
| A connector call | Cancelled. The statement may have run. |

- **Two capability words,** `actor-async` and `connect-async`, and the app's upgrade floor
  gate the deploy.

## 9. What is built already

**A deploy refuses what it cannot judge.** Every component that a deploy publishes or brings
back (given, kept, rolled back to, or restored with a whole app) is checked. If it imports a
`wasmkeep:*` interface, or a version of one, that this `wasmkeep` does not link, it is
refused, whatever the live nodes announce. The message names the package and asks for a newer
`wasmkeep`. So a deployer of today refuses `0.3.0` without knowing it.

## Alternatives

- **Make the existing functions `async` in `0.2.0`,** or add the interfaces there. A published
  version would change its content, and some binding generators may not read `async func`.
- **Only `async` functions in `0.3.0`.** The deploy could not tell who uses the new waits.
- **A separate package.** It would split the actor's interface in two for good.
- **Handles to start and poll, for 0.2 components.** A resource that can outlive its event, and
  work in every SDK. `call-many` remains the answer there.
- **Asynchronous statements.** The actor has one connection, and the statement is the fast part.
- **A pending call that ends after its event.** Work that outlives its event is refused by
  ADR 0048.

## Consequences, if built

- An event that writes three rows durably waits about once, not three times.
- An unknown outcome can be reached in one more way: a component that answers before it awaited.
- The host binds the shared interfaces under two versions.

## Open

- Asynchronous `delete-self-durable`, files, streamed bodies, streamed rows, and calls from a
  front.
- Whether an event needs a bound on buffered connector answers: up to 64 MiB.
- Whether the host bindings of two versions of one package live beside each other: the first thing
  to try.
