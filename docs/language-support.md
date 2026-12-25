# Guest language support policy

Status: final, 2026-12-15.

## 1. What this policy covers

A **guest language** is a language in which an actor (a WasmKeep class) is written. WasmKeep runs actors as **WebAssembly components** in Wasmtime. This policy says which guest languages WasmKeep supports, at what level, what each level promises, and how a language moves between levels.

It does **not** cover:
- **Host or embedding languages**: languages that *run* Wasmtime inside their own programs. WasmKeep's host is written in Rust; an embedding does not let anyone write an actor.
- **Client libraries**: code that *calls* a WasmKeep cluster from outside, over HTTP or WebSocket. Any language with an HTTP client can do that.

Two rules frame everything below:
- **A tier states only WasmKeep's promise**: how a language is tested, how complete its SDK is, and whether its SDK changes come with deprecations. It is not a statement about the language, and not a security rating.
- **The tools are open to every language, whatever its tier** (section 4).

## 2. Terms

A component and a WASI version are separate things: "component" is the binary format and its typed interfaces; "WASI 0.2" and "WASI 0.3" are sets of interfaces a component may import.

| Term | Meaning |
|---|---|
| **Component** | A WebAssembly binary in the Component Model format: its imports and exports are typed by WIT interfaces. WasmKeep runs components only. |
| **Core module** | A plain WebAssembly module: its imports and exports are core functions over integers, floats and linear memory. It may carry WIT metadata in a custom section (what `wasm-tools component embed` or a bindings generator adds), but it is still not a component. WasmKeep never runs a core module as an actor. |
| **WASI 0.1** (preview 1) | The older system interface for core modules: POSIX-like functions imported from `wasi_snapshot_preview1`, with no WIT. |
| **WASI 0.2** (preview 2) | System interfaces defined in WIT for components (`wasi:io`, `wasi:clocks`, `wasi:http`, ...). **WasmKeep's baseline.** |
| **WASI 0.3** | A revision of those interfaces built on the Component Model's native async (`stream`, `future`, async functions); `wasi:io` and its pollables are gone. It is not a superset of 0.2: a host serves both side by side. In WasmKeep it is an **opt-in** world on nodes started with `--experimental-wasi-0-3`, until the 1.0 decision record. |
| **WasmKeep world** | The WIT world `wasmkeep:actor` (storage, alarms, calls, WebSockets, outbound HTTP, the exported hooks) an actor implements. |
| **Bindings** | The code that lets a language call and implement WIT interfaces through the canonical ABI. A **bindings generator** (`wit-bindgen`, or a componentizer's own) writes it from the WIT; handwritten glue is possible, but no SDK relies on it. Without bindings, a language cannot implement the WasmKeep world, whatever its build path. |
| **Preview1 adapter** | A module built and versioned with Wasmtime that implements the WASI 0.1 functions on top of WASI 0.2, so `wasm-tools component new --adapt` can turn a 0.1 core module into a 0.2 component. It comes in three flavours (reactor, command, proxy); an actor is a reactor, so WasmKeep uses the **reactor** one. It maps the language runtime's own system calls and nothing else. |
| **SDK** | WasmKeep's library for a language over its bindings. The **core list**: the actor hooks, storage, alarms, calls, WebSockets, outbound HTTP (one request, and several at once), and the key-value, queue and workflow clients. **Extras**, listed per language and not required by any tier: fronts, `call-many`, the database pattern, typed clients, the scaling patterns. |
| **Shared tests** | The test apps every language passes identically: the counter, the chat room and the jobs app, run against the same server tests and the same wire vectors. |

## 3. Build paths

How a toolchain produces a component decides what a developer has to do and what can break. Five classes. N, T and M describe the **technique**; W and A describe **who owns the adapter step** when a 0.1 module is converted. A language's class is that of the pinned pipeline its WasmKeep SDK (or recipe) uses and CI runs, not what its toolchain could do in principle.

| Class | What happens | Who maintains the conversion | In WasmKeep (2026-12) |
|---|---|---|---|
| **N: native target** | The compiler or its linker writes a component, and the language's runtime calls WASI 0.2 (or 0.3) directly | The language toolchain | Rust (`wasm32-wasip2`), C / C++ (wasi-sdk's `wasm32-wasip2`), Go on TinyGo (`-target=wasip2`), C# (componentize-dotnet, NativeAOT-LLVM) |
| **T: component-aware tool** | One tool embeds a runtime or wraps the build, and emits the component and its bindings. Several run the preview1 adapter **internally** | The tool's maintainers | TypeScript (componentize-qjs, ComponentizeJS), Python (componentize-py), standard Go (componentize-go) |
| **M: no-WASI module** | The toolchain builds a core module with no WASI imports; `wasm-tools component embed` and `component new` wrap it without an adapter. It still needs bindings and the WIT metadata | The language toolchain plus `wasm-tools` | MoonBit |
| **W: WasmKeep-wrapped** | The toolchain builds a WASI 0.1 reactor module that already contains the bindings; **WasmKeep's tooling** applies the preview1 adapter it pins and checks the result | WasmKeep: the adapter is pinned per release and its output is covered by the shared tests in CI | Zig, D (the SDKs' build scripts over `scripts/componentize-core.sh`; `wasmkeep build` applies the same adapter) |
| **A: user-run adapter** | The same conversion, but the **developer** obtains the adapter, chooses its version and runs the step | The developer | Any recipe outside WasmKeep's tooling |

Precedence: when WasmKeep's tooling supplies and pins the adapter, the path is **W**; it is **A** only when the developer supplies or versions the adapter. A language whose toolchain gains a native target moves from W to N when its SDK switches (C and C++ did, with wasi-sdk's `wasm32-wasip2`).

**What the adapter changes, whoever runs it** (classes W and A, and class T tools that use it internally):
- **The language's own runtime sees only WASI 0.1**: no sockets and no HTTP from its standard library. Outbound HTTP through the SDK works, because `wasi:http` and the whole WasmKeep world are bound by the bindings as real component imports and exports; the adapter is not in that path.
- **The adapter does not decide WASI 0.3.** Async imports and exports come from the bindings. A component built through the adapter can implement a 0.3 world when its bindings support Component Model async; it then imports 0.2 interfaces (for its runtime) and 0.3 interfaces (for the world) together, and WasmKeep's 0.3 world links both. A language has no 0.3 path while its bindings lack async.
- **Version rule.** The adapter must not be newer than the WASI 0.2.x the node provides; it need not have the node's exact version. A component built with a release's pinned adapter runs on that release and on later ones.
- **The adapter does not replace bindings.** It maps 0.1 calls and nothing else.

These limits show in a language's WASI 0.3 column and its stated limits, not in its tier. A class A path limits a language to Experimental at most (section 5), because nothing WasmKeep tests covers the step.

## 4. Tools are open to every language

WasmKeep's build tooling is not tied to a tier. The WIT files of the WasmKeep world, the pinned adapter and the build command work for any language, Unlisted ones included.

**Bring your own module or component.** A component you built needs no build step: `wasmkeep deploy` checks it as it is, and `wasmkeep build` refuses it rather than rewrite it. For a core module, `wasmkeep build MODULE -o OUT`:
- **componentizes** a WASI 0.1 **reactor** core module that **already implements the actor bindings** (built from the WasmKeep WIT with a bindings generator or equivalent glue), with the pinned adapter;
- **checks** the result as `wasmkeep deploy` checks a class: its imports, the compile with the core WebAssembly features the node enables, and the link against the WasmKeep world. What depends on the live nodes is judged at deploy;
- **refuses** with a named error (`missing-bindings`, `unresolved-imports`, `deploy-check-failed`, ...), and then writes nothing.

What it never does:
- create missing behaviour: no stubbed or trapping imports, no generated exports;
- guess: a command module (`_start`) is refused with a message, not wrapped with another adapter flavour;
- fetch tools or adapters silently: the adapter is pinned and verified by digest, and its version and digest are printed and recorded in the component;
- optimize or virtualize: no `wasm-opt`, no virtual filesystem, unless asked;
- accept a module that needs a WebAssembly feature the node is built without (garbage collection, exceptions, threads).

Passing the check means the component links and can be deployed. It is **not a tier and not a security endorsement**; the node validates every component again at deploy time.

**The WIT and the bindings recipes** are published for every generator `wit-bindgen` supports, not only for languages with a WasmKeep SDK.

## 5. The tiers

Four states. A language (or, where they differ, one of its build paths) is in exactly one.

### Supported

**Entry criteria (all required):**
1. **Build path**: class N, T, M or W for WASI 0.2.
2. **Bindings**: maintained. Either the generator has a release in the last 12 months and is not marked unmaintained by its authors, or WasmKeep owns the generated bindings as source and can regenerate them. In both cases the SDK names an owner, pins the versions reproducibly, and the shared tests exercise every interface of the core list.
3. **Toolchain**: a release in the last 12 months that is not labelled preview, beta or release candidate (0.x version numbers are fine: most of the ecosystem is 0.x), and no upstream change in the last 12 months that forced a source-incompatible change on users of the WasmKeep SDK.
4. **SDK coverage**: the core list of section 2. Extras are listed per language and not required.
5. **Tests**: the counter, the chat room and the jobs app pass the shared tests, and the language's nightly case has been green for the 90 days before promotion.
6. **Numbers**: component size, CPU per request and memory per resident actor, measured by `bench/run.sh` and published with the conditions to reproduce them. Measured and stated; **no threshold** (section 9).

**What WasmKeep promises:**
- CI with pinned tool versions, in one job that builds every language and runs the shared tests against each. It runs on **every push to `main` and to a release branch, nightly, and by hand**, and a release is built only from a commit where it passed. **It does not run on a pull request**, nor in the merge queue: those run the Rust tests, the server's tests that build TypeScript guests, every Rust example, and the C SDK's unit tests; one that touches an SDK, a shared vector file or the WIT runs the unit tests of the other SDKs too, and what an SDK lacks must be in [`sdks/gaps.txt`](../sdks/gaps.txt), with an issue. So a change that breaks another language is found after it is merged, and is fixed before the next release.
- Examples and docs kept current, with the language's limits stated.
- No breaking change to its SDK without a deprecation: the old form keeps working, with a note in the release notes, for at least one minor release before it is removed. From `1.0`, the `1.x` rules apply.
- Bugs triaged like any other bug.

**Labels**, beside the tier:
- **Recommended**: one Supported language, the one a new user should pick when they have no preference: class N, no embedded runtime, the reference SDK that gets each feature first. Today Rust.
- **Embedded runtime**: the component carries an interpreter or a managed runtime (JavaScript, Python, standard Go, C#). It is larger and uses more memory per actor; the numbers say how much.

**Exceptions.** A Supported language that fails one criterion may stay Supported under a time-boxed exception: granted by the project owner, for at most two minor releases, renewable once, and recorded in the release notes and in section 10 with its deadline and the work that ends it (fix, or demote). Several gaps of the same criterion count as one. An exception never covers a user-run adapter (class A).

### Experimental

**Entry:** a counter built with WasmKeep's SDK or bindings passes the shared counter test in WasmKeep's CI, and the language does not meet every Supported criterion. The page says which criteria are missing.

**What WasmKeep promises:**
- The same CI job, so a red one holds the next release until it is fixed or the case is taken out.
- Examples and the limits, stated with numbers where they exist.
- **No compatibility promise**: the SDK may change in any release.

### Partial / community

**Entry:** a documented recipe or a community SDK whose counter passed the shared counter test at a recorded WasmKeep version, with a **named maintainer**, but which is not in WasmKeep's nightly CI (section 8 says how one enters).

**What WasmKeep promises:** the recipe in the docs, with the version it last passed on. No SDK from WasmKeep, no CI, no compatibility promise.

### Unlisted (watch)

No counter has passed the shared test, or a recipe was withdrawn. The language has no tier. It may carry a **watch note**: what would have to change (a native target, bindings, a componentizer, a WebAssembly feature decision) for it to enter. "Should work" is not a tier.

## 6. WASI 0.3 status (a separate column)

WASI 0.3 is not a tier. Each language, and each engine where they differ, lists one state:

| State | Meaning |
|---|---|
| **Verified** | A counter built for WasmKeep's opt-in 0.3 world passes in WasmKeep's CI; the row says which tests |
| **Upstream** | The toolchain builds 0.3 components upstream; not tried in WasmKeep |
| **Limited** | Upstream builds them with limits (a patched compiler, sync imports only, bindings partly done) |
| **In progress** | Upstream work announced, no usable build yet |
| **None** | No path today: the language's bindings have no Component Model async |
| **Unknown** | Not determined |

A Supported language may be 0.2-only. If the 1.0 decision record makes 0.3 the default world, that does not by itself remove WASI 0.2: 0.2 components keep running unless that record says otherwise, with notice.

## 7. Moving between tiers

| Move | When | How |
|---|---|---|
| **Unlisted -> Experimental** | A counter passes the shared test in nightly CI | A pull request adding the SDK or example and the nightly case |
| **Unlisted -> Partial** | A recipe's counter passes once and a maintainer is named | A pull request adding the recipe and the recorded version |
| **Partial -> Experimental** | WasmKeep (or the maintainer, by pull request) adds the nightly case | As above |
| **Experimental -> Supported** | Every Supported criterion holds | Stated in the release notes |
| **Supported -> Experimental** | A criterion stops holding and no exception is granted or its deadline passes | Announced in the release notes one minor release before it takes effect, with the reason |
| **Experimental -> Partial or Unlisted** | The nightly case has been red for 30 days because of the language's toolchain or its SDK, with no fix in sight | Stated in the release notes; the example stays as a recipe (Partial) if it still builds and someone maintains it, otherwise it is removed with a watch note |
| **Partial -> Unlisted** | The recipe no longer builds, or its maintainer has not answered for 60 days | Removed from the docs with a watch note |
| **Any -> withdrawn** | The maintainer asks, the upstream project is abandoned, or a security problem has no fix | Stated in the release notes with the reason |

Rules:
- **Whose failure it is.** A red case caused by a WasmKeep regression or a CI outage is WasmKeep's bug: it is fixed, and it never counts against the language. Only failures of the language's toolchain, its bindings or its SDK count toward a move.
- **Reviews.** Every minor release checks each language against its tier's criteria, and no language goes more than a quarter unchecked. Watch notes are re-checked each quarter.
- **Immediate review** on a security advisory in a toolchain or an embedded runtime, or when an upstream project is archived or declared unmaintained.
- **History.** Every move is added to section 11.

**WebAssembly features gate artifacts, not languages.** A component that needs a core feature the node is built without (garbage collection, exceptions, threads) cannot run, whatever language produced it. Enabling such a feature is its own decision, taken in the 1.0 decision record at the latest. A feature alone does not make a language usable: it still needs bindings and a build path. Until then Kotlin, Java, Scala, Dart and OCaml stay Unlisted for their garbage-collected outputs.

## 8. Community SDKs and recipes

- **Entry:** a pull request with the recipe or SDK, a counter that passes the shared counter test, the pinned tool versions, and a named maintainer (listed in `CODEOWNERS`). It enters as Partial, or as Experimental when it comes with a nightly case WasmKeep agrees to run.
- **Licence:** contributions are under the repository's licence.
- **Ownership:** the named maintainer answers issues and keeps it building. WasmKeep publishes packages only for SDKs it maintains itself.
- **Orphans:** no answer from the maintainer for 60 days moves it down one tier (section 7).
- **Promotion to Supported** needs WasmKeep to take over the promises of that tier, so it needs a maintainer inside the project.

## 9. Security, limits and measurements

- **One sandbox for every tier.** Every component runs in the same Wasmtime sandbox with the same limits (memory, CPU, open requests) set by the node, and can do only what its imports allow. A tier is not a security boundary, and neither is the build check: the node validates every component at deploy.
- **Embedded runtimes are part of your component.** An interpreter or runtime compiled into a component (CPython, QuickJS, StarlingMonkey, Go's or .NET's runtime) is fixed when the component is built. A security fix in that runtime needs a rebuild and a redeploy of the component; upgrading the server does not patch it. WasmKeep's release notes say when a pinned toolchain or runtime version changes for a security reason.
- **Supply chain.** CI pins every toolchain version; tools that download binaries are pinned by digest.
- **Licences.** A WasmKeep release lists the adapter it bundles and that adapter's licence. A component that embeds a runtime carries that runtime's licence; the language page names each runtime so you can check its terms before distributing a component.
- **Measurements.** For each language with numbers, the docs publish component size, cold start, CPU per request (median and tail), memory per resident actor and peak memory, as far as `bench/run.sh` measures them, with the machine, the versions and the command to reproduce them. They are measured values, not thresholds or budgets: no tier requires a number to be below a limit, and limits are a property of the node, not of the tier.

## 10. Placement (2026-12-24)

| Language | Class | Tier | WASI 0.3 | Reason and stated limits |
|---|---|---|---|---|
| Rust | N | **Supported (Recommended)** | Verified (the server's 0.3 tests; not yet the shared language tests) | Native target, in-repo bindings, the reference SDK |
| TypeScript / JavaScript on QuickJS (default) | T | **Supported** (embedded runtime) | Upstream (componentize-qjs 0.6 has an async runtime; WasmKeep pins 0.5, built sync) | Maintained tool, core list complete, numbers; few Web APIs |
| TypeScript / JavaScript on StarlingMonkey | T | **Supported** (embedded runtime) | In progress | Maintained tool, core list complete, numbers; the largest JavaScript component |
| Go (TinyGo) | N | **Supported** | None | Native target and full core list. Bindings by `wit-bindgen go` (the generator standard Go uses), on a patched copy of their runtime support that the SDK carries, since upstream's does not build with TinyGo. Garbage-collector pauses show in the tail CPU numbers |
| Python | T | **Supported** (embedded runtime) | Upstream (componentize-py 0.26) | Maintained tool, core list complete (outbound HTTP: `http.fetch` and `http.fetch_all`), numbers. The largest component |
| C / C++ | N | **Supported** | Limited (wasi-sdk has a `wasm32-wasip3` target; C async bindings in progress) | Native target, core list complete (outbound HTTP: `wk_http_fetch` and `wk_http_fetch_all`), numbers. Built with wasi-sdk's `wasm32-wasip2` target, with no adapter |
| Zig | W | **Supported** | None (its bindings have no async) | Core list complete over the C SDK (outbound HTTP: `wk.fetch` and `wk.fetchAll`), numbers |
| Go (standard) | T | **Supported, by exception until 2027-03-10** (criterion 5; embedded runtime) | Limited (componentize-go builds async worlds only with a patched Go, for `runtime.wasiOnIdle`, golang/go#76775, not in a Go release; the 0.2 world builds with a released Go) | Maintained tool, core list complete (alarms included, on both Go paths), numbers, tools pinned by digest. Its chat room and jobs app entered nightly CI on 2026-12-10, so the 90 days of green nightly end on 2027-03-10; ends by: that window passing green; otherwise Experimental. Its component carries Go's runtime: 2.75 MB and 1.89 MB per resident actor, against 116 KB and 368 KB on TinyGo (its earlier bindings) in the same run |
| D | W | **Experimental** | Unknown | Missing the batch helper (criterion 4) and numbers (criterion 6); `-betterC` only |
| MoonBit | M | **Experimental** | In progress (its bindings model `future` and `stream`; untried) | Missing the batch helper and numbers; a breaking upstream change in 2026 (criterion 3) |
| C# / .NET | N | **Experimental** (embedded runtime) | In progress | A counter on the raw bindings; no SDK, and every upstream release is a preview (criteria 3 to 6) |
| Blood | W | **Experimental** | None (its bindings have no async) | The counter and outbound HTTP, over the C SDK. No WebSockets, calls, batch helper or pattern clients (criterion 4), no chat room or jobs app (criterion 5), no numbers (criterion 6); early pre-alpha, no compatibility between releases (criterion 3) |
| Goose | N | **Experimental** | None (its bindings have no async) | The counter and outbound HTTP, over the C SDK. No WebSockets, calls, batch helper or pattern clients (criterion 4), no chat room or jobs app (criterion 5), no numbers (criterion 6). No threads. Its stacks' limit is checked by the SDK's build, for one version of Goose |
| Nim, Odin, Haskell | - | **Unlisted (watch)** | - | No counter has been built. Nim compiles to C and could use the C SDK; Odin (LLVM) and Haskell (a WASI 0.1 backend) would need the C bindings through their foreign-function interface and class W |
| Kotlin, Java, Scala, Dart, OCaml | - | **Unlisted (watch)** | - | Garbage-collected WebAssembly (section 7); Kotlin's prototype also needs a forked generator and exceptions; Java and Dart have no maintained WASI component path |
| Swift | - | **Unlisted (watch)** | - | No WASI 0.2 target and no guest bindings generator |
| Ruby, PHP, Lua | - | **Unlisted (watch)** | - | No componentizer for an arbitrary world; `wit-dylib` is the likely route |
| Grain, Crystal, Elixir / Erlang | - | **Unlisted** | - | No component output found |
| AssemblyScript, JavaScript via Javy | - | **Unlisted** | - | Core modules only, by their projects' choice (carried over from an earlier check, not re-verified on this date) |

No language is Partial / community today.

## 11. Tier history

| Date | Language | Change | Reason |
|---|---|---|---|
| 2026-12-15 | All | This policy replaces the tiers Recommended, Supported, Experimental, Not yet | "Recommended" becomes a label of Supported; "Not yet" becomes Unlisted |
| 2026-12-15 | Zig, C / C++ | "Recommended once it has a guide" dropped | One language carries the label |
| 2026-12-15 | Python, C / C++, Zig | Supported by exception until 0.18 | Outbound HTTP missing from the SDK (criterion 4) |
| 2026-12-15 | Go (TinyGo) | Supported by exception until 0.18 | Bindings generator marked unmaintained upstream (criterion 2) |
| 2026-12-18 | Go (TinyGo) | Supported (exception ended) | The SDK moved to `wit-bindgen go`, maintained upstream, and carries the patched runtime support it needs on TinyGo (criterion 2 met) |
| 2026-12-18 | C / C++ | Build class W to N; tier unchanged | The SDK links with wasi-sdk's `wasm32-wasip2` target, so the toolchain writes the component and no adapter is involved |
| 2026-12-18 | Go (standard) | Supported by owner exception: 90-day nightly window ends 2027-03-10 | Every other criterion holds: numbers measured, tools pinned by digest, alarms in the shared tests (criterion 5 excepted) |
| 2026-12-18 | Python | Supported (exception ended) | Outbound HTTP in the SDK, `fetch` and the batch helper (criterion 4 met) |
| 2026-12-18 | C / C++ | Supported (exception ended) | Outbound HTTP in the SDK, `fetch` and the batch helper (criterion 4 met) |
| 2026-12-18 | Zig | Supported (exception ended) | Outbound HTTP in the SDK, `fetch` and the batch helper, over the C SDK's (criterion 4 met) |
| 2026-12-24 | Blood | Unlisted (watch) to Experimental | A counter passes the shared test in nightly CI, on an SDK over the C SDK |
| 2026-12-24 | Goose | Unlisted (watch) to Experimental | A counter passes the shared test in nightly CI, on an SDK over the C SDK |

## 12. Review of this policy

The policy itself is reviewed at each minor release with the placements, and before `1.0`. A change to a criterion is announced one minor release before it can demote a language.
