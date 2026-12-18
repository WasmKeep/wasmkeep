# WASI 0.3 (experimental)

An actor class can be built for WASI 0.3 instead of 0.2: its HTTP handler
is then `wasi:http/handler@0.3.0`, an `async` export, and inside one event
it can wait on several things at once (two outbound requests, a clock and
a request) and write its response body after the handler has returned.
Classes built for 0.2 run unchanged beside it, in the same process and the
same app. The design is [ADR 0048](adr/0048-wasi-0-3-beside-0-2.md) and its
amendment of 2026-12-05; this page is how to use it, and what it does and
does not promise.

Example: [`examples/counter-p3`](../examples/counter-p3), the Rust counter
built for 0.3.

**Experimental, for code you trust.** Wasmtime, the engine WasmKeep runs
components on, heads its WASI 0.3 support "experimental, unstable and
incomplete", and says that fixes limited to it get no patch release: a
security fix to those paths may come only with a new Wasmtime major
version, while WasmKeep pins one Wasmtime version per release. So the
world is off by default, and turned on per node by its operator. A node
that runs code from others should not turn it on.

## Turn it on

On every node of the app:

```bash
wasmkeep serve --experimental-wasi-0-3 ...
```

or, in a [node file](reference/node-file.md):

```toml
[process]
experimental-wasi-0-3 = true
```

While developing, `wasmkeep dev --experimental-wasi-0-3` runs such a
class the same way, with crate directories or a project file.

Like `placement`, it applies to every app of the process. Without it:

- the engine is built as before the world existed, without the component
  model's asynchronous support;
- a component that imports or exports any `wasi:*@0.3.*` interface is
  refused when it is loaded, with an error that names the import and the
  flag: `the component needs WASI 0.3 (it imports or exports
  wasi:http/handler@0.3.0), which this node runs only with
  --experimental-wasi-0-3`. `serve` given such a component exits with it;
  a node that follows an app whose deployed version holds one is not
  ready on that version, and says why.

A node that opted in announces the capability word `wasi3`. A deploy, or
a rollback, of a version that holds a 0.3 component is refused while a
live node of the app does not announce it, naming the nodes. So in a
cluster, every node of the app opts in, or no 0.3 component is deployed.
A node started later without the opt-in cannot run that version: it is
not ready on it, and its error names the flag. A whole-app restore
(`wasmkeep backup restore`) whose deployed version holds a 0.3 component
is refused the same way, before anything is written, while a node
registered for the app, stopped or not, does not announce it: those are
the nodes that will start on what it restores.

`wasmkeep deploy` reads components of either world whatever the machine
it runs on: the live nodes decide.

A component is built for 0.3 when its own imports or exports name a
`wasi:*@0.3.*` interface. One whose names are all 0.2 but which uses the
component model's asynchronous ABI, in itself or in a component it nests
(a function lifted or lowered `async`, a stream, a future, `task.return`),
is refused when it is loaded on a node that opted in, and by a deploy: it
would otherwise run under the 0.2 rules, which it does not keep. A node
without the opt-in refuses it too, as Wasmtime does any use of that ABI.

## Build a Rust actor for it

Rust first: the other languages follow as their tools build a 0.3
component ([languages](languages.md)). The world is `wasmkeep:wasi3/actor`,
in [`crates/wasmkeep-wit/wasi3`](../crates/wasmkeep-wit/wasi3). It
includes the same `wasmkeep:actor@0.2.0` interfaces as the 0.2 world, from
[`crates/wasmkeep-wit/wit`](../crates/wasmkeep-wit/wit), so a guest
resolves both directories, the 0.2 one first:

```rust
wit_bindgen::generate!({
    path: ["wit", "wasi3"],          // copies of the two directories
    world: "wasmkeep:wasi3/actor",
    generate_all,
});
```

with `wit-bindgen = { version = "0.63", features = ["async", "async-spawn"] }`,
built with plain cargo for `wasm32-wasip2`. The Rust SDK's helpers
(`wasmkeep_sdk::http`, the clients) are for the 0.2 world; a 0.3 guest
uses the generated bindings directly, as the example does.

## What changes, and what does not

- **One event at a time, as before.** An asynchronous handler does not
  make an actor concurrent: its next event starts when this one has
  ended, in arrival order. A call back into an actor already in the
  chain is `reentrant`.
- **`wasmkeep:actor` calls block.** Its functions (`storage`, `actors`,
  `alarms`, ...) are the 0.2 world's, synchronous: while one runs, no
  other task of the instance runs. Several calls to other actors at once
  are still `calls.call-many`. `wasmkeep:connect` links as in 0.2, under
  the same rule.
- **The event ends when the response is complete**: the handler has
  returned and the body it handed over has ended, or at the event's wall
  (30 s by default), whichever comes first. The wall covers the handler,
  every task it started and the body.
- **Nothing outlives the event.** Work still pending when the event ends
  never runs: no task left waiting resumes in a later event. The instance
  is discarded after every event, and the next one starts on a fresh
  instance with the actor's database as the event left it. What a 0.3
  actor keeps between events is in its database, never in memory. A
  guest that wants work done after its response sets an alarm or calls
  an actor, as a 0.2 guest does. Each event counts an activation and a
  hibernation in the metrics.
- **The CPU budget** (`--cpu-budget-ms`) counts guest code of every task
  of the event together. A task waiting on a clock, a stream or a call is
  not charged; it is bounded by the wall instead. Past the budget the
  instance is discarded and the event fails, as in 0.2.
- **The response body is read whole** before the response goes out, at
  most 16 MiB (the request body's limit); past that the event fails with
  a 500. Streaming it to the client is not built.
- **Outbound HTTP** (`wasi:http/client@0.3.0`) goes through the node's
  egress check, as 0.2's does: the same policy (`--allow-outbound`, private
  addresses refused), the same limits and metrics, and it ends with the
  event.
- **What a 0.3 component may import**: the `wasmkeep:*` interfaces; every
  WASI 0.2 interface the 0.2 world links (Rust's standard library on
  `wasm32-wasip2` still imports `wasi:cli@0.2`); and, of 0.3,
  `wasi:http/types` and `client`, `wasi:clocks` (`types`,
  `monotonic-clock`, `system-clock`), `wasi:random` and `wasi:cli`
  (`environment`, `exit`, the standard streams and terminals). Not
  provided: `wasi:sockets@0.3` and `wasi:filesystem@0.3`. A component that
  imports either, or another 0.3 interface not listed, is refused when it
  is loaded, naming the import.
- **The lifecycle exports stay synchronous**: `on-init`, `on-alarm` and
  the WebSocket hooks are the 0.2 world's. Do not wait on a 0.3 import
  inside them; the handler is the place for asynchronous work.
- **Actor classes only.** A front built for 0.3 is refused at deploy,
  naming the import; build the front for 0.2.

## Known Wasmtime advisories on these paths

WasmKeep pins Wasmtime 50.0.5. Two advisories that Wasmtime 51's release
notes list touch paths of the asynchronous support:
[GHSA-xrvr-8678-5wp8](https://github.com/bytecodealliance/wasmtime/security/advisories/GHSA-xrvr-8678-5wp8)
(a panic when a component cancels a stream or future copy on the wrong
end) and
[GHSA-5m8g-xhq4-4h93](https://github.com/bytecodealliance/wasmtime/security/advisories/GHSA-5m8g-xhq4-4h93)
(unbounded host memory from empty writes to `AsyncWriteStream`, a WASI 0.2
path). Both are fixed in 50.0.2.
Of the December 2026 advisories,
[GHSA-hp5q-cm98-8mcj](https://github.com/bytecodealliance/wasmtime/security/advisories/GHSA-hp5q-cm98-8mcj)
(a 0.3 response body shorter than its `content-length` can end without
an error) is fixed in 50.0.4, and the two others on these paths
([GHSA-jhrw-5vg6-wjrr](https://github.com/bytecodealliance/wasmtime/security/advisories/GHSA-jhrw-5vg6-wjrr),
[GHSA-52vg-7v39-w5jm](https://github.com/bytecodealliance/wasmtime/security/advisories/GHSA-52vg-7v39-w5jm))
affect 51.0.0 only.
[GHSA-gcf4-4grr-pjg8](https://github.com/bytecodealliance/wasmtime/security/advisories/GHSA-gcf4-4grr-pjg8)
(RUSTSEC-2026-0691: a guest re-entered on an async fiber, for example to
lower values into a WASI 0.3 stream, could use about twice
`max_wasm_stack` and abort the host) is fixed in 50.0.5; WasmKeep keeps
Wasmtime's default stack sizes, which it lists as not affected. The pinned
version carries every fix.

## If an advisory lands that the pinned Wasmtime does not fix

ADR 0048's amendment, section 3: a patch release first turns the opt-in
off. Its nodes refuse every 0.3 component, citing the advisory, whatever
their configuration says, and stop announcing `wasi3`; an app whose
deployed version holds a 0.3 component is not ready on them until it is
rolled back, or deployed again without it. Classes built for 0.2 are not
affected. A fixed Wasmtime may then be taken out of cycle.

## Deploying with an older `wasmkeep`

From this release on, a deploy, a rollback and a whole-app restore refuse
any component, given, kept or brought back, that imports a `wasmkeep:*`
interface the `wasmkeep` doing it does not link, whatever the live nodes
announce: `class c imports wasmkeep:actor/storage-async@0.3.0, which this
wasmkeep (0.14.0) does not link`. Use the `wasmkeep` of the nodes' release,
or a newer one, to deploy, roll back and restore
([ADR 0052](adr/0052-asynchronous-variants-of-wasmkeep-actor.md), section 9).
