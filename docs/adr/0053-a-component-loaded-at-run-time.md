# 0053. A component loaded at run time

- Status: proposed (2026-12-10), not built.
- Milestone: `0.14.0` for this record; the build comes after `0.15.0`
  (the [roadmap](../../ROADMAP.md), "After that"). The release that
  builds it is called "the building release" below.
- Follows: [ADR 0008](0008-deploy-and-rolling-upgrades.md) and
  [ADR 0013](0013-access-rules-and-config-in-deploys.md) (what a deploy
  carries, and the event that takes one class),
  [ADR 0016](0016-secrets-in-the-bucket.md) (values read with `env.get`),
  [ADR 0021](0021-the-app-model.md) (the app model),
  [ADR 0023](0023-the-front.md) (the front's slots and budgets),
  [ADR 0025](0025-calling-several-actors-at-once.md) (deadlines less a
  margin), [ADR 0030](0030-files-and-static-assets.md) (files),
  [ADR 0032](0032-external-databases-and-brokers.md) (the import gated
  at deploy, section 15; `wasi:sockets` later, section 14),
  [ADR 0038](0038-several-apps-per-process.md) (several apps in one
  process), [ADR 0043](0043-rolling-upgrades.md) (words, the floor, the
  gate table) and [ADR 0048](0048-wasi-0-3-beside-0-2.md) (two worlds
  chosen by a component's imports; nothing outlives its event; the
  per-node opt-in and the kill switch of its amendment).
- Related: [ADR 0052](0052-asynchronous-variants-of-wasmkeep-actor.md)
  (asynchronous variants of `wasmkeep:actor`), which gives a 0.3 caller
  a way not to block on a loaded component.
- Amends, when built: [ADR 0043](0043-rolling-upgrades.md), section 2,
  the rows "Guest interface" (a new package gated on the word `load`)
  and "Component cache" (a second cache, for loaded components). Nothing
  else: no bucket format changes.

## Context

Every component a node runs today came through a deploy: an operator,
or the app's CI, uploads the classes and the front, each node downloads
and compiles them, and every actor of a class runs the same code (ADR
0008, ADR 0013). That fits code the app's authors wrote.

It does not fit code that is chosen while the app runs, which the
[use cases](../use-cases.md) already name:

- **A customer's plugin** in a SaaS product: a pricing rule, a webhook
  transform, a validation step, one per tenant of the product, changed
  by that customer whenever they like.
- **A script** a user of the app writes in a language that compiles to
  a component, run against that user's data.
- **Generated code**: a tool a model wrote for one conversation of an
  agent actor.

Today such an app has three bad choices. It can deploy each plugin as a
class, which makes the operator's deploy the path of every customer's
change, grows the manifest without bound and compiles every plugin on
every node at every version. It can run an interpreter inside its own
component, which is slow and gives the plugin everything the actor
has. Or it can run the plugin elsewhere and call it over HTTP, which
leaves the sandbox the app chose WasmKeep for.

What this record must keep:

- An actor runs one event at a time, and nothing of it runs between its
  events (ADR 0048, sections 2 and 4).
- The CPU budget and the wall of an event bound everything done for it,
  and what a plugin adds in memory, outbound requests and pool slots has
  a fixed ceiling per event, per app and per node.
- A deployed component never changes behaviour because another app, or
  another actor, loaded something.
- Both worlds: whatever is decided here works for a 0.2 caller and a
  0.3 caller, and for a 0.2 or a 0.3 loaded component, with the 0.3
  cases behind ADR 0048's opt-in.

Read in the code for this record: the engine and its pooling allocator
(`crates/wasmkeep-runtime/src/runtime.rs`: per-memory cap, two memories
and 32 core instances per component, one CPU meter per store), the
compile cache (`crates/wasmkeep-runtime/src/cache.rs`: keyed by the
engine's hash and the bytes, pruned to 1 GiB and 1024 entries, loaded as
native code only from a private directory), the actor and front linkers
(`actor/classes.rs`, `front.rs`: WASI 0.2 plus `wasmkeep:actor` and
`wasmkeep:connect`, interface by interface), and the deploy's import
check (`apps/readers.rs`, `check_imports`). Statements about Wasmtime
not seen there are marked *(not verified)*.

## Decision

### 1. What is loaded, and by whom

- **A caller** is an actor, during one of its events, or the front,
  during one request. The caller imports a new package,
  `wasmkeep:load@0.1.0`. A component that does not import it is
  unchanged.
- **A loaded component** is any component that exports the fixed
  interface `wasmkeep:loaded/entry@0.1.0` (section 4) and imports
  nothing beyond what a loaded component may be linked with (section 3).
  It is not a class, has no address, no database, no alarm, no socket
  and no files. It cannot be called by anything but the instance's
  caller, and it never outlives the caller's event (section 6).
- **One level only.** `wasmkeep:load` is never linked into a loaded
  component: one that imports it is refused at load with
  `not-granted("wasmkeep:load/loader@0.1.0")`. A plugin that wants
  another plugin asks its caller, which can load both.

### 2. Where the bytes come from

**The caller hands the bytes to the host. The host stores nothing in
the bucket.**

- `load(bytes)` takes the component's bytes from the caller's memory.
  Where the caller got them is the app's business: its own files (ADR
  0030), its database, a response from outbound HTTP, a call to another
  actor that keeps a tenant's plugins. The host computes the SHA-256 of
  the bytes and returns a handle that carries it.
- `load-known(digest)` returns a handle without the bytes when this
  process has compiled that digest **for this app** and still holds it
  (section 7). Otherwise it returns `ok(none)`, and the caller supplies
  the bytes. It returns an error only for what `load` would also refuse
  without looking at bytes (`disabled`, `busy`). A caller never learns from `load-known` whether another app
  loaded a digest: the memory map is keyed by app, and so is the disk
  cache's directory (ADR 0038 puts several apps in one process).
- **Size**: at most 16 MiB of bytes by default
  (`--max-loaded-component-bytes`, at most 32 MiB, so the copy stays
  under the host-call bound of `DEFAULT_MAX_HOSTCALL_BYTES`, 36 MiB).
  Larger is `too-large`, refused before anything is compiled.
- **Why not by digest from the bucket.** A host-kept store of loaded
  components would be a new key family under `apps/` or `state/`, with
  its own writer, garbage collection (ADR 0012), backup (ADR 0033) and a
  row in the gate table, for bytes the app already keeps where it wants.
  Keeping the host out of storage leaves the bucket's formats as they
  are, and lets an app delete a plugin by deleting its own copy.
- **Why not deployed with the app.** That is a class, or a composition
  (section 11); a deploy is exactly what this record avoids.

### 3. Grants: a subset of the caller's own

A loaded component is linked against a fixed, small set of interfaces.
What it may do through them is decided per instance by the **grants**
its caller passes, and a grant only ever narrows what the caller itself
may do at that moment.

| Interface | Linked | Without a grant | With a grant |
|---|---|---|---|
| `wasi:clocks`, `wasi:random` | Always | As for an actor | Same |
| `wasi:io` (`streams`, `error`, `poll`) and `wasi:http/types` | Always, since outbound HTTP and stdout use their types | As for an actor; a stream is only ever one this instance was given | Same |
| `wasi:cli` stdout and stderr | Always | Written to the caller's guest log, tagged with the digest's first 12 hex digits, under the caller's log rate | Same |
| `wasi:cli` environment, `wasi:filesystem`, `wasi:sockets` (0.2) | Inert, as for an actor (toolchains import them unused) | Empty, or refused at each call | No grant exists |
| `wasi:http` outgoing | Always | Every request refused (`HTTP-request-denied`) | Only to the granted origins (scheme, host, port), **and** through the caller's own egress hooks: the same policy check (ADR 0048, section 7: one check), the same per-actor request and lookup allowances (`EgressHooks`, shared, not copied), the same refusal once the caller's replication stopped, and the same cut of open requests at the event's end. A granted origin the egress policy refuses stays refused, and a plugin's requests are counted against the caller's, never beside them |
| `wasmkeep:actor/env@0.2.0` (and the same `env` of `0.3.0`, [ADR 0052](0052-asynchronous-variants-of-wasmkeep-actor.md), once built) | Always | `get` returns none for every name | `get` answers for the granted names only, with the value the caller's class would read in the same event |
| Anything else (`storage`, `alarms`, `actors`, `calls`, `websockets`, `blobs`, `wasmkeep:connect`, `wasmkeep:load`, `wasi:sockets@0.3`) | Never | Refused at load: `not-granted(<import>)` | No grant exists in the first build |

- **Imports are checked at load, grants at each call.** A component that
  imports an interface of the last row is refused at load, with the
  import named. One that imports `wasi:http` without being granted an
  origin loads, and its requests are refused; toolchains import more
  than they call, and refusing at load would refuse them all.
- **Subset by construction.** Each grant is a filter placed in front of
  a host function the caller can already reach, evaluated with the
  caller's class as its event took it (ADR 0013, "Rules and values
  belong to the class an event takes"). Granting an origin the node's
  egress policy refuses gives nothing; granting a name the caller's
  class does not have gives none. There is no grant that adds a
  capability.
- **The caller's database is never granted.** A plugin with a SQL handle
  could read and change everything the actor holds, and an actor's
  database has one writer, the actor's event. A plugin that needs state
  gets it as input and returns what should be kept; the caller writes
  it. An app that wants a plugin's state kept apart runs one actor per
  plugin instance (the use cases' "one actor per tenant or plugin
  instance"), and that actor loads the plugin.
- **No calls to actors in the first build.** A call carries its caller's
  value (`x-wasmkeep-caller`), and the callee trusts it (ADR 0023,
  `caller()`). A plugin calling as its caller is a confused deputy; a
  caller value of its own (a fourth part, a new `x-wasmkeep-*` header)
  is a signed-format change. Left to a later record (Not decided here).
- **What the caller grants it owns.** A granted secret name together
  with a granted origin lets the plugin send that secret to that origin.
  That is the caller's choice, as it would be to send the secret there
  itself; the SDKs' documentation says so next to the grant.

### 4. The interfaces

The caller's package. Plain value types and two resources, no `wasi:io`
pollable or stream, so it links unchanged in both worlds (ADR 0048,
section 6, and ADR 0032's rule for its package):

```wit
package wasmkeep:load@0.1.0;

interface types {
    record grants {
        /// Origins, `https://api.example.com` or `https://h:8443`.
        /// At most 16. Empty: no outbound HTTP.
        http: list<string>,
        /// Names `env.get` may read. At most 64. Empty: none.
        env: list<string>,
        /// Memory for the instance, in bytes; 0 is the node's default.
        /// Above the node's ceiling is refused, not lowered.
        memory-bytes: u64,
        /// CPU for each `run`, in milliseconds; 0 is all the caller's
        /// event has left, less the reserve (section 5).
        cpu-ms: u32,
    }

    variant load-error {
        /// Loading is off on this node; the text says why.
        disabled(string),
        too-large,
        /// Not a component, or it does not compile; the text says why.
        invalid(string),
        /// An import a loaded component may not have, named.
        not-granted(string),
        /// It exports no `wasmkeep:loaded/entry@0.1.0`.
        no-entry,
        /// A WASI 0.3 component on a node that does not opt in.
        needs-wasi3,
        /// The node's compile or instance slots are taken; retry later.
        busy,
        /// The caller's deadline passed while waiting.
        timeout,
        /// The component's start (its start functions and
        /// initialisers, which run guest code) failed as a `run`
        /// would; the instance was never made.
        start(run-error),
    }

    variant run-error {
        /// The entry returned an error of its own.
        failed(string),
        /// It trapped; the instance is gone.
        trapped(string),
        /// It used its CPU; the instance is gone.
        cpu-budget,
        /// It needed more memory than granted; the instance is gone.
        memory,
        /// The caller's deadline, less the reserve, passed.
        timeout,
        /// The input or the output passed 16 MiB.
        too-large,
        /// An earlier `run` ended this instance.
        dead,
    }
}

interface loader {
    use types.{grants, load-error, run-error};

    resource component {
        /// The SHA-256 of the bytes, 64 lowercase hex digits.
        digest: func() -> string;
        instantiate: func(grants: grants) -> result<instance, load-error>;
    }

    resource instance {
        run: func(entry: string, input: list<u8>) -> result<list<u8>, run-error>;
    }

    load: func(bytes: list<u8>) -> result<component, load-error>;
    /// `ok(none)`: not held for this app on this node; hand the bytes.
    load-known: func(digest: string) -> result<option<component>, load-error>;
}
```

The loaded component's side:

```wit
package wasmkeep:loaded@0.1.0;

interface entry {
    /// `entry` names a function of the plugin's own choosing;
    /// input and output are bytes the two sides agree on (JSON, say).
    run: func(entry: string, input: list<u8>) -> result<list<u8>, string>;
}

world loaded {
    export entry;
}
```

- **Bytes in, bytes out.** The caller was compiled before the plugin
  existed, so it cannot hold typed bindings for it. A dynamic call with
  component-model values would need a value encoding across the guest
  boundary and a dynamic value type in every SDK. Bytes cost one
  convention, which the SDKs wrap (Rust and TypeScript first: a JSON
  helper on each side).
- **A 0.3 loaded component** exports the same interface; its `run` may
  be lifted as `async` by its toolchain. The host drives it to the end
  of the call (section 9).
- The package names and the WIT are a proposal; the build may change
  them, and the docs follow.

### 5. Budgets

Everything a loaded component does is charged to its caller's event,
and the caller always keeps enough to answer.

- **CPU.** Each instance runs in a **store of its own** (its host data,
  its limits, and a trap that cannot reach the caller's store), created
  with the runtime's own-budget store (`new_metered_async_store_with_budget`).
  Its budget for one `run` is `cpu-ms` if given, and never more than
  what the caller's event has left **less a reserve of 5 ms**. What the
  run used is then charged to the caller's event, so the caller's
  budget after the call is what it had less the plugin's CPU *(not
  verified: whether the caller's `CpuMeter` can be debited directly or
  the charge is applied at the next tick; the build says which, and the
  test of section 13 holds either way)*. Past it: `cpu-budget`, and the
  instance is discarded. The caller's own instance is untouched.
- **Instantiation is a run.** `instantiate` executes guest code (start
  functions and initialisers), which can also wait on host calls, as an
  actor's own instantiation does (`actor/state.rs`, bounded by the wall
  for that reason). So it runs under the same CPU share, the same
  deadline and the same memory rules as a `run`, and what it used is
  charged to the caller whether it succeeds or not. A failure there is
  `start(<run-error>)`: `start(trapped)`, `start(cpu-budget)`,
  `start(memory)`, `start(timeout)`; no instance is made, and its slot is
  returned at once.
- **Wall.** A `run`, an `instantiate` and a `load` that waits for a
  compile slot end at
  the caller's deadline less a margin kept to answer, as `call-many`'s
  entries do (ADR 0025): an actor's call deadline (its event's wall less
  5 s, or a fifth of a wall shorter than 25 s), the front's call
  deadline for the front (ADR 0023, Limits). Past it: `timeout`.
- **Memory, in aggregate.** All loaded instances of one event share one
  memory allowance, `--max-loaded-memory-bytes` per event (default
  64 MiB). One counter, shared by the stores' limiters, counts every
  linear memory and table of every loaded instance of the event, their
  initial sizes included (a component may have two memories in the
  pool, `MAX_MEMORIES_PER_COMPONENT`). An instance's `memory-bytes` only
  lowers its own part. A growth that would pass either fails inside the
  plugin; an initial size that would pass it is `start(memory)`; a
  plugin that traps on a failed growth gives `memory`. This is on top of
  the caller's own instance, whose limits do not change: an actor using
  a plugin can hold its own memory plus at most this allowance.
- **Slots.** A loaded instance takes a slot of the instance pool, as a
  front request does. `--max-loaded-instances` (default
  `max_instances.div_ceil(20)`, 50 for the default pool) reserves them
  the way `--max-front-requests` does: the resident-actor limit becomes
  `max_instances - max_front_requests - max_loaded_instances`, and
  `serve` refuses values that leave actors no room. At most 4 loaded
  instances live at once per event. Past either: `busy`, without
  instantiating.
- **Shares between apps.** In a process that serves several apps, the
  loaded-instance slots, the compile slots and the bytes of compiled
  components held in memory (section 7) are shared budgets in the sense
  of [ADR 0038](0038-several-apps-per-process.md): each app has an equal
  part, half of it a floor never lent, and an app takes nothing above
  its part while another app below its own waits. One app's plugins
  cannot take every slot.
- **Input and output.** At most 16 MiB each, as an actor call's body.
- **Logs.** The plugin's stdout and stderr count against its caller's
  guest log rate.

### 6. Lifetime

- **An instance lives at most until its caller's event ends.** The host
  drops every loaded instance of an event when the event ends, however
  it ends (answered, trapped, cut at the wall). One instance may be run
  several times within the event, and keeps its memory between those
  runs.
- **It is not cached across events.** An instance kept between events
  would be state outside the actor's database, lost at hibernation, at a
  move and at a restart without anyone choosing it, and would hold a
  pool slot while the actor sleeps. Instantiation from a prepared
  component is cheap with the pooling allocator; the cost that matters
  is the compile, and that is cached (section 7).
- **A component handle** is a reference to the node's compiled artifact.
  It too is dropped at the event's end; the next event takes a new one
  with `load-known` or `load`.
- **After a trap, a CPU cut or a memory cut** the instance is discarded
  at once; later `run` calls on its handle return `dead`.

### 7. Compiling and the caches

- **Compiles are bounded.** At most 2 compiles of loaded components run
  at once on a node (`--max-loaded-compiles`), and at most 1 per app;
  a caller waiting for a slot waits within its deadline (section 5). A
  token bucket per app bounds the compile rate (default 30 a minute per
  node). Past it: `busy`. A compile is host CPU, not the guest's
  budget; these bounds are what keep an app from turning the compiler
  into a CPU burner.
- **A compile runs in a child process, never in the node's.** Slots and
  rates bound how many compiles run, not what one costs: Cranelift
  cannot be stopped half way *(not verified for the pinned line)*, and
  an input-size limit says nothing about the compiler's memory, while an
  out-of-memory abort or a stack overflow in the node's process is not a
  panic anything can catch. So the node runs each compile in a child of
  its own binary (an internal subcommand), with an address-space limit
  (default 1 GiB, `--max-loaded-compile-bytes`), a CPU-time limit
  (default 20 s) and a wall after which the node kills it. The child
  writes the precompiled artifact into the second cache's private
  directory (below), and the node then loads it through
  `ComponentCache`, exactly as it loads an artifact it compiled itself:
  the same engine hash, the same ownership and mode checks. Killed,
  aborted, out of memory or over its time: the caller gets
  `invalid("the component could not be compiled within the node's
  limits")`, the node logs the digest and the cause, and nothing is
  cached. A node on a platform where it cannot set both limits on the
  child does not announce `load` (section 8) *(not verified per
  platform: the build lists which)*. The child costs a process start
  per compile, which the cache makes rare.
- **A caller whose deadline passes** while its compile runs gets
  `timeout`; the child goes on within its own limits, and its result is
  cached if it succeeds, so the retry finds it.
- **A compile that crashes the child** is a bug in Wasmtime, reported
  upstream with the digest; the fuzz target of section 13 looks for
  them.
- **A cache of its own.** Compiled loaded components go to a second
  `ComponentCache` under the node's cache directory, one subdirectory
  per app, with their own bounds (default 256 MiB and 256 entries per
  node). They never evict a deployed class's artifact, so a burst of
  plugins cannot make every deployed class recompile at the next
  restart. The same rules hold as for the first cache: keyed by the
  engine's hash and the bytes, loaded as native code only from a
  private directory.
- **A memory map per app**, digest to the prepared component. It is
  what `load-known` reads. It is lost at restart; the disk cache still
  saves the compile when the caller hands the bytes again.
- **Bounded by the bytes held, not by entries.** A compiled component
  stays in memory as long as anything holds it: the map, a handle, or
  an instance. So the bound is on the code bytes of every compiled
  loaded component this process holds, by any of these
  (`--max-loaded-code-bytes`, default 256 MiB per node, shared between
  apps as section 5 says). Eviction from the map frees only what no
  handle or instance holds; a `load` or a `load-known` that would take a
  new component past the bound, once the map has evicted what it can,
  is `busy`, and nothing is compiled or loaded. Handles and instances end
  with their event (section 6), so what they hold returns within one
  wall.

### 8. The capability word, the opt-in and the gate

- **The word `load`.** A node of the building release announces it in
  its heartbeat when it links `wasmkeep:load` **and its operator allowed
  loading** (`serve --allow-loaded-components`, or
  `allow-loaded-components = true` under `[process]` in the node file;
  both names a proposal). Off by default: loading turns Wasmtime's
  compiler from something only deployers reach into something whatever
  the app accepts can reach, and the operator decides that per node, as
  ADR 0048's amendment lets the operator decide the 0.3 world.
- **The import is gated at deploy**, as `wasmkeep:connect` is (ADR
  0032, section 15): a version in which any class or the front imports
  an interface of `wasmkeep:load` is refused while the app's upgrade
  floor is below the building release or a live node of the app does not
  announce `load`. `check_imports` learns the package, for the
  components given and for those a deploy keeps or a rollback brings
  back. The error names the nodes and the flag. A deployer of a release
  without the package does not know it; the rule
  [ADR 0052](0052-asynchronous-variants-of-wasmkeep-actor.md) sets for
  the release that ships the experimental 0.3 world (refuse an import of
  a `wasmkeep:*` package version the deployer does not link, in every
  component a deploy publishes or reactivates) refuses it there, and
  once the app is finalized at the building release no older deployer
  writes to it (ADR 0043, section 3).
- **A node that starts without the opt-in** while the deployed version
  holds such a component cannot link it: it is not ready on the version,
  or `serve` exits at start, with an error naming the flag, as ADR
  0048's amendment, section 6, says for `wasi3`.
- **The kill switch.** If an advisory lands on a path only loading uses
  (the compiler on hostile input, say) and the pinned Wasmtime has no
  fix, a patch release turns loading off **without unlinking it**:
  `load` and `load-known` return `disabled`, with a text that names the
  advisory, and the node keeps announcing `load`, so the app stays ready
  and its callers take their error path. Unlinking would make every
  node not ready on the app's version instead. The maintainers decide
  case by case, as for the 0.3 world.
- **No bucket format.** Nothing new is written to the bucket. The gate
  table gains no row of its own: "Guest interface" covers the new
  package, and "Component cache" the second cache.

### 9. The two worlds

The loaded component's linker is chosen by its own imports, as a class's
is (ADR 0048, section 1), and independently of the caller's.

| Caller | Loaded component | What happens |
|---|---|---|
| 0.2 | 0.2 | The base case. The caller blocks in `run` until it returns |
| 0.2 | 0.3 | Needs the node's 0.3 opt-in; otherwise `needs-wasi3` at load. The host drives the plugin's store until `run` returns. If tasks of the plugin are still pending then, the instance is discarded (ADR 0048, section 4, applied per `run`) and the discard is counted; the result already returned stands |
| 0.3 | 0.2 or 0.3 | As above for the plugin. `wasmkeep:load@0.1.0`'s functions are plain, so a `run` blocks the caller's whole instance (ADR 0048, section 6). A non-blocking `run` is for the asynchronous version of the caller's packages ([ADR 0052](0052-asynchronous-variants-of-wasmkeep-actor.md)), not this one |
| The front | Either | As for an actor, with the front's budgets. Its instance serves one request (ADR 0023), so its loaded instances end with it |

- **A node without the 0.3 opt-in** refuses a 0.3 loaded component at
  load, with `needs-wasi3`, and a 0.2 one as usual. Unlike a 0.3 class,
  this is not a deploy gate: a node's answer here depends on its
  opt-in, which is why ADR 0048's amendment asks every node of an app to
  opt in, or none, and the docs repeat it for loading.
- **ADR 0048's kill switch** turns 0.3 loaded components off with the
  rest of the 0.3 world: `needs-wasi3`, with the advisory in the log.

### 10. Failure cases

| Case | What the caller sees | What else |
|---|---|---|
| Not a component, malformed, or does not validate | `invalid(why)` | Counted; nothing cached |
| Compile fails, or the compiling child crashes, runs out of memory or time | `invalid(why)` | The digest and the cause logged; the node's process is not affected |
| `instantiate`: the start traps, runs out of CPU, memory or time | `start(<run-error>)` | Charged to the caller; no instance; the slot returned |
| Loaded code bytes, event memory allowance or an app's share used up | `busy`, or `start(memory)` for memory | |
| Bytes over the limit | `too-large` | Nothing hashed or compiled |
| An import outside section 3's set, `wasmkeep:load` included | `not-granted(import)` | |
| No `entry` export | `no-entry` | |
| 0.3 component without the opt-in | `needs-wasi3` | |
| Compile, rate or instance slots taken | `busy` | Counted per app |
| Deadline while waiting for a compile | `timeout` | The compile finishes in its slot and is cached |
| The plugin returns its own error | `failed(text)` | The instance stays usable |
| Trap (unreachable, out of bounds, stack) | `trapped(text)` | Instance discarded; the caller's instance is not affected |
| CPU past its share | `cpu-budget` | Instance discarded; the caller keeps its 5 ms reserve |
| Memory past its grant | `memory`, or `failed` if the plugin handles the failed growth itself | |
| Wall | `timeout` | Instance discarded |
| Output over 16 MiB | `too-large` | Instance discarded |
| Outbound HTTP to an origin not granted | The plugin sees `HTTP-request-denied` | Counted under the caller's class, the origin not logged |
| A plugin that floods its logs | Lines dropped under the caller's rate | |
| The caller traps or is cut while a `run` is in progress | The caller's event fails as today | Every loaded instance of the event is dropped with it |
| The actor moves, hibernates or its node restarts | Next event: `load-known` may return `ok(none)` | The caller hands the bytes again; the disk cache usually saves the compile |
| Loading turned off by the kill switch | `disabled(text)` | The app stays ready |
| A malicious component | One of the above | It is in the same sandbox as an actor, with less (section 3). [Security](../security.md)'s pre-alpha caveat applies, and more so: the compiler is now reachable by whatever the app accepts, which is why the opt-in exists |

### 11. Composing at deploy time is not the answer

Composing components at deploy time (linking a plugin into a class's
component in the CLI, before `deploy`) is planned separately and is
useful: it is how an app reuses a library component, or ships a
known set of plugins, without a host change. It is not run-time
loading:

- **Who changes it.** A composition is a deployed class: changing it is
  a deploy, by whoever may deploy. A plugin changes when its customer
  saves it.
- **How many.** A composition is one component per class. A product with
  10,000 customers' plugins would need 10,000 classes or one class
  holding all of them, recompiled at every deploy, on every node.
- **What it may do.** A composed plugin's imports are the class's own:
  the database, calls, secrets, unless the composition virtualizes each
  of them, which the CLI would have to get right for every plugin.
  Section 3 gives a loaded one less by construction.

They meet in one place: a loaded component may itself be a composition,
built by whoever supplies it. Neither replaces the other.

### 12. Mixed versions and the way back

- **Rolling to the building release** changes nothing until a version
  importing `wasmkeep:load` is deployed, which the gate of section 8
  refuses until the floor is there and every live node announces
  `load`.
- **Turning the opt-in off on one node** of an app whose version imports
  the package makes that node not ready on the version (section 8). To
  turn loading off everywhere without that, deploy a version that does
  not import it first, then remove the opt-in.
- **Going back to an older release.** The floor of ADR 0043 is never
  lowered, and the gate of section 8 needs it at the building release
  before any version may import the package. So:
  - *Before the app's upgrade is finalized* no version can import it,
    nothing of loading is in use, and the nodes go back as for any
    release.
  - *After the finalize* no node below the floor may serve the app,
    whatever the app imports (ADR 0043, section 3); this record adds
    no way back and needs none. To stop loading there, deploy a version
    without the import, then remove the opt-in, or rely on the kill
    switch's `disabled`.
- **Nothing to migrate.** No bucket object, no manifest line, no secrets
  scope. The second cache is a node-local directory that an older
  release ignores.

## Consequences

- An app can run code it did not write, chosen while it runs, in the
  sandbox it already uses, with less than its own rights, and pays for
  it from its own event's budgets.
- No new bucket format and no new manifest line; one capability word,
  one per-node opt-in, one gated package.
- The compiler becomes an attack surface for whatever the app accepts.
  Run in a limited child process, bounded per app and per node, opt-in
  per node, with a kill switch; not removed.
- Plugins hold no state across events; an app keeps it in the caller's
  database or in a plugin's own actor.
- The pool gives a slice to loaded instances, as it does to the front.

## Alternatives

- **Each plugin a class, deployed.** The operator's deploy on every
  customer's change, an unbounded manifest, and every plugin compiled on
  every node at every version. Section 11's points also apply.
- **An interpreter in the guest** (a JavaScript or Lua engine in the
  actor). Works today without any host change, and stays the answer
  for small scripts. It is slow, it puts the plugin in the actor's
  instance with all the actor's rights, and its limits are the
  interpreter's, not the host's.
- **A store of loaded components in the bucket, by digest.** A new key
  family with its own writer, collector, backup and gate, for bytes the
  app already keeps (section 2).
- **Instances kept per actor across events.** State outside the
  database, lost without a choice, and a pool slot held while the actor
  sleeps (section 6).
- **Compiling in the node's process**, bounded by slots and rates
  only. Nothing bounds one compile's memory there, and a compiler abort
  takes every app of the node with it (section 7).
- **The plugin in the caller's store.** One store means one limiter and
  one CPU meter for both, a plugin trap that poisons the caller, and
  host data that would have to answer two sets of imports. A store each
  is simpler and safer.
- **Typed dynamic calls** (component-model values across the guest
  boundary). A value encoding and a dynamic type in every SDK, for what
  bytes and a JSON helper do.
- **Granting the caller's database, calls or files.** Section 3: one
  writer per database; a confused deputy for calls; files are the
  caller's namespace (ADR 0030, section 1).
- **Unlinking the package on a node that turns loading off.** Makes the
  app's version not ready there; `disabled` keeps it ready, with an
  error the caller handles.
- **No opt-in, on by default.** Every app on every node would expose the
  compiler to what it accepts, without the operator choosing.

## Not decided here

- A caller value of a loaded component's own, and with it calls to
  actors from a plugin.
- A database of a plugin's own, kept by the host per (caller, digest).
- Streamed input and output, and a non-blocking `run`: with the
  asynchronous version of the packages
  ([ADR 0052](0052-asynchronous-variants-of-wasmkeep-actor.md)).
- `wasi:sockets` for a loaded component: not before ADR 0032, section
  14's per-class grant exists, and then only as a subset of it.
- Whether Winch (Wasmtime's baseline compiler) is used for loaded
  components, to trade run speed for compile time.
- Signing of loaded components, or an allowlist of digests per app. The
  app can do either before calling `load`.

## Tests

To build with it:

1. **The base case**, per world pair of section 9 that the node allows:
   a caller loads a plugin that reverses its input, runs it twice in one
   event, and gets both answers; `load-known` finds it in the next event
   on the same node, and returns `ok(none)` for another app in the same
   process.
2. **Grants narrow, never widen**: with an origin granted and the node's
   egress policy refusing its address, the request is refused; with the
   address allowed and no origin granted, it is refused; with both, it
   goes. `env.get` of a name not granted is none; of a granted one, the
   value the caller reads.
3. **Imports refused at load**, each named: `storage`, `actors`,
   `blobs`, `wasmkeep:connect`, `wasmkeep:load` (no nesting),
   `wasi:sockets@0.3`.
4. **Budgets**: a spinning plugin is cut at its share and the caller
   still answers within its reserve; the caller's CPU after the call is
   reduced by what the plugin used; a growing plugin gets `memory`; a
   sleeping one gets `timeout` before the caller's wall; a fifth
   instance in one event gets `busy`; a full slot reserve gets `busy`
   while actors keep their room.
5. **Lifetime**: an instance is gone after its event (a later `run` on
   a handle kept in guest memory cannot reach it); a trap leaves `dead`;
   a 0.3 plugin with a pending task is discarded after `run` and counted;
   a start function that spins or traps gives `start(...)` and is
   charged to the caller.
6. **Shared allowances**: four instances in one event together cannot
   pass the event's memory allowance; a plugin's outbound requests take
   the caller's per-actor allowance (the caller's next request is refused
   when the plugin holds them all) and are refused once the caller's
   replication stopped; one app filling its loaded slots and code bytes
   leaves another app its floor.
7. **Compiles**: 50 callers loading 50 distinct components at once never
   run more than 2 compiles, nor 2 of one app; the rate limit gives
   `busy`; loading 300 components never evicts a deployed class's
   artifact from the first cache; a component built to make the
   compiler use more memory than the child's limit gives `invalid`, and
   the node's memory does not move; a handle held across `busy` keeps
   the code bytes under their bound.
8. **The gate**: a deploy importing `wasmkeep:load` is refused beside a
   live node without the word and beside a floor below the building
   release, and so is a rollback that brings such a component back; a
   node started without the opt-in is not ready on that version, naming
   the flag; the kill switch returns `disabled` and the node stays
   ready. A case in `scripts/mixed-version.sh` with the previous release
   on one side.
9. **Hostile bytes**: a fuzz target feeds arbitrary bytes to `load` and
   to `instantiate`; no input crashes the node, and a compiler panic
   becomes `invalid`.

**The soak cell, after the building release's tag.** Three nodes opted
in, under the exit cell's load: an app whose actors each load one of
100 distinct plugins (a fifth of them spinning, trapping or growing
memory), with one node restarted half way. It reports: the callers'
p99 against the same load without loading; compiles run and cache hits;
`busy` and each `run-error` by case; the node's memory over the run
(bounded, not growing with loads); that no deployed class recompiled
after the restart; and the 0.2 app beside it, whose delivery p99 and
CPU must stay within its last soak's.
