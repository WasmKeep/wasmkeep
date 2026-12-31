# WASI 0.3 (experimental)

Build a Rust actor whose handler is `async`: in one event it can wait for
several things at once, such as two outbound requests and a clock. Actors built
for WASI 0.2 run beside it, unchanged. Most apps do not need this. To send
several requests together, WASI 0.2 has [a batch
call](languages.md#several-outbound-requests-at-once).

**Only for code you trust.** Wasmtime, the engine, calls its WASI 0.3 support
"experimental, unstable and incomplete", and does not promise patch releases for
it. A security fix may need a new major version of Wasmtime. Do not turn it on
where you run code from others.

## Turn it on

On **every** node of the app:

```bash
wasmkeep serve --experimental-wasi-0-3 ...
```

or in the [node file](../reference/node-file.md):

```toml
[process]
experimental-wasi-0-3 = true
```

On your machine, use `wasmkeep dev --experimental-wasi-0-3`. The flag counts for
every app of the process.

If a live node of the app does not have it, a deploy or a rollback of such a
component is refused and names the node. A node that starts later without it is
not ready on that version. The error begins like this, with the first WASI 0.3
name that it finds:

```text
the component needs WASI 0.3 (it imports or exports `wasi:http/handler@0.3.0`), which this node runs only with `--experimental-wasi-0-3`
```

A restore of the whole app with `wasmkeep backup restore` is refused the same
way, and there a stopped node counts too.

## Build an actor

Start from [`examples/counter-p3`](../../examples/counter-p3). Use plain cargo
for `wasm32-wasip2`, with
`wit-bindgen = { version = "0.63", features = ["async", "async-spawn"] }`:

```rust
wit_bindgen::generate!({
    path: ["wit", "wasi3"],          // copies of the two directories
    world: "wasmkeep:wasi3/actor",
    generate_all,
});
```

Copy [`wit`](../../crates/wasmkeep-wit/wit) and
[`wasi3`](../../crates/wasmkeep-wit/wasi3), and keep that order. The helpers of
the Rust SDK are for WASI 0.2: use the generated bindings. No other language is
ready yet.

## What to know

- **One event at a time, as before.** `async` does not make an actor handle two
  events at once.
- **Calls to `wasmkeep:actor` and `wasmkeep:connect` still block:** storage,
  alarms, calls to other actors. For several actors at once, use `call-many`.
- **Nothing stays in memory after an event.** The instance is thrown away each
  time. Keep everything in the database.
- **Nothing runs after an event.** It ends when the handler has returned and the
  body is complete, or after 30 seconds. For work after the answer, set an
  alarm.
- **The CPU budget** counts all the tasks of the event together. Waiting is
  free.
- **The answer is not streamed.** It is read whole first, 16 MiB at most. A
  larger one fails with a 500.
- **Outbound HTTP** has the same rules and limits as with 0.2.
- **`on-init`, `on-alarm` and the WebSocket hooks are synchronous.** Do not wait
  on a 0.3 import in them.
- **Actors only.** A front built for 0.3 is refused.
- **You can import** every WASI 0.2 interface as before, and of 0.3 `wasi:http`
  (`types` and `client`), `wasi:clocks`, `wasi:random` and `wasi:cli`. There is
  no `wasi:sockets` and no `wasi:filesystem` at 0.3: a component that imports
  one is refused.
- A component with only 0.2 names that uses the asynchronous ABI inside is
  refused too.

Deploy, roll back and restore with the `wasmkeep` of the nodes' release, or a
newer one.

## Security fixes

WasmKeep uses Wasmtime 50.0.5. It has the fixes for every known advisory on
these paths:

| Advisory | Problem | State |
| --- | --- | --- |
| [GHSA-xrvr-8678-5wp8](https://github.com/bytecodealliance/wasmtime/security/advisories/GHSA-xrvr-8678-5wp8) | A panic when a stream or future copy is cancelled on the wrong end | Fixed in 50.0.2 |
| [GHSA-5m8g-xhq4-4h93](https://github.com/bytecodealliance/wasmtime/security/advisories/GHSA-5m8g-xhq4-4h93) | Unbounded memory from empty writes, also in WASI 0.2 | Fixed in 50.0.2 |
| [GHSA-hp5q-cm98-8mcj](https://github.com/bytecodealliance/wasmtime/security/advisories/GHSA-hp5q-cm98-8mcj) | A body shorter than its `content-length` ends without an error | Fixed in 50.0.4 |
| [GHSA-gcf4-4grr-pjg8](https://github.com/bytecodealliance/wasmtime/security/advisories/GHSA-gcf4-4grr-pjg8), RUSTSEC-2026-0691 | A guest could use too much stack and stop the host | Fixed in 50.0.5 |
| [GHSA-jhrw-5vg6-wjrr](https://github.com/bytecodealliance/wasmtime/security/advisories/GHSA-jhrw-5vg6-wjrr), [GHSA-52vg-7v39-w5jm](https://github.com/bytecodealliance/wasmtime/security/advisories/GHSA-52vg-7v39-w5jm) | - | Only 51.0.0 is affected |

**If an advisory comes without a fix for this version,** a patch release of
WasmKeep turns the feature off, whatever your configuration says. An app with a
0.3 component is then not ready until you roll it back or deploy it without that
component. Actors for 0.2 are not affected.

[ADR 0048](../adr/0048-wasi-0-3-beside-0-2.md) has the design.
