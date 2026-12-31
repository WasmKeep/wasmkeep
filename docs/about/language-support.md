# Which languages are supported, and how

What WasmKeep promises for each language in which you can write an actor, and
how a language moves up or down. To choose a language, read
[Languages](../build/languages.md).

This is about code that runs **inside** WasmKeep. Any language with an HTTP
client can call a cluster from outside.

| Tier | What WasmKeep promises |
| --- | --- |
| **Supported** | A full SDK, tested before every release. No breaking change without a deprecation. |
| **Experimental** | A counter works and is tested. The SDK may change in any release. |
| **Partial** (community) | A recipe that worked once, with a named maintainer. No tests by WasmKeep. None today. |
| **Unlisted** | Nothing works today. |

A tier says what WasmKeep promises. It does not judge the language, and it is
not a security rating. [Build tools](#build-tools-for-every-language) work for
every language, whatever its tier.

## Where each language stands

The build classes are [below](#how-a-component-is-built).

| Language | Tier | Class | WASI 0.3 | Why this tier |
| --- | --- | --- | --- | --- |
| Rust | **Supported, recommended** | N | Verified, by the server's 0.3 tests only | The reference SDK |
| TypeScript, JavaScript on QuickJS (default) | **Supported** (embedded runtime) | T | Upstream: componentize-qjs 0.6; WasmKeep pins 0.5 | Few Web APIs |
| TypeScript, JavaScript on StarlingMonkey | **Supported** (embedded runtime) | T | In progress | The largest JavaScript component |
| Python | **Supported** (embedded runtime) | T | Upstream: componentize-py 0.26 | The largest component |
| Go (TinyGo) | **Supported** | N | None | The SDK carries a patched copy of the bindings' runtime support, as upstream's does not build with TinyGo |
| Go (standard) | **Supported, by exception until 2027-03-10** (embedded runtime) | T | Limited: needs a patched Go (golang/go#76775) | Its chat room and jobs app are tested since 2026-12-10. The 90 green days of criterion 5 end on 2027-03-10; if they fail, it becomes Experimental |
| C, C++ | **Supported** | N | Limited: a `wasm32-wasip3` target, async bindings in progress | - |
| Zig | **Supported** | W | None | Built over the C SDK |
| D | **Experimental** | W | Unknown | No batch call for outbound HTTP (4), no numbers (6). `-betterC` only |
| MoonBit | **Experimental** | M | In progress; not tried | No batch call (4), no numbers (6), a breaking upstream change in 2026 (3) |
| C#, .NET | **Experimental** (embedded runtime) | N | In progress | A counter on the raw bindings: no SDK, and every upstream release is a preview (3 to 6) |
| Blood | **Experimental** | W | None | A counter and outbound HTTP only (4, 5), no numbers (6), early pre-alpha (3) |
| Goose | **Experimental** | N | None | A counter and outbound HTTP only (4, 5), no numbers (6), no threads |

The numbers in the last column are the [criteria](#supported) that a language
misses.

### Languages that do not work today

Checked on 2026-12-15, except AssemblyScript, Lua and Javy (an earlier check)
and Rattle (read on 2026-12-24, not tried).

| Language | What blocks it |
| --- | --- |
| Nim, Odin, Haskell | Nobody has built a counter. Nim compiles to C and could use the C SDK. Odin and Haskell would call the C bindings through their foreign-function interface |
| Kotlin | Garbage-collected WebAssembly with exceptions, and a forked bindings generator |
| Java | No maintained compiler or bindings generator for a WASI component |
| Scala, OCaml, Dart | Garbage-collected WebAssembly |
| Swift | No bindings generator for imports, no WASI 0.2 target |
| Ruby, PHP | No tool that makes a component of the interpreter |
| Lua | `wit-dylib` cannot export what an actor needs yet, and needs WebAssembly exceptions |
| Grain, Crystal, Elixir, Erlang | No component output found |
| AssemblyScript, JavaScript with Javy | Core modules only, by their projects' choice. For JavaScript, use the TypeScript SDK |
| [Rattle](https://github.com/anthropics/rattle) | Its compiler targets x86-64 Linux only, and it is an unmaintained research preview |

WasmKeep's engine is built without garbage-collected WebAssembly, exceptions and
threads. A component that needs one cannot run, whatever its language. Turning
one on is a decision of its own, taken by 1.0 at the latest. The language would
still need bindings and a way to build a component.

## The tiers

### Supported

A language needs all of these:

1. **Build class** N, T, M or W, for WASI 0.2.
2. **Bindings** that are maintained: a release of the generator in the last 12
   months, or generated bindings that WasmKeep owns and can make again. The
   versions are pinned, the SDK names an owner, and the shared tests use every
   interface that criterion 4 needs.
3. **Toolchain** with a release in the last 12 months that is not a preview,
   beta or release candidate, and no upstream change in that time that broke
   users' source. A version 0.x is fine.
4. **SDK** with the hooks, storage, alarms, calls, WebSockets, outbound HTTP
   (one request, and several at once), and the key-value, queue and workflow
   clients. Fronts, typed clients and the rest are extras.
5. **Tests**: the counter, the chat room and the jobs app pass the shared tests.
   They have been green every night for 90 days.
6. **Numbers**: component size, CPU for each request and memory for each actor,
   measured by `bench/run.sh` and published. There is no limit to meet.

WasmKeep then promises:

- **Tests** with pinned tools on every push to `main`, every night, and before
  every release. They do not run on a pull request, so a change that breaks a
  language is found after the merge and fixed before the next release.
- **Examples and docs** kept current, with the language's limits.
- **A deprecation first.** The old form keeps working for at least one minor
  release, with a note in the release notes. From 1.0, the 1.x rules apply.
- **Bugs** handled like any other.

**Recommended** is a label for one Supported language, the one to take without a
preference: class N, no embedded runtime, each feature first. **Embedded
runtime** means that the component carries an interpreter or a managed runtime,
so it is larger and uses more memory.

### Exceptions

A Supported language that misses one criterion can stay for a limited time. The
project owner grants it for at most two minor releases, renewable once. The
release notes and this page give the deadline and the work left. Class A never
gets an exception.

### Experimental

A counter passes the shared test in WasmKeep's CI, and at least one criterion of
Supported is missing. This page says which. WasmKeep promises:

- **Tests** in the same CI job as the Supported languages: a failure holds the
  next release until it is fixed or the case is taken out. Blood and Goose have
  nightly jobs of their own instead, which do not hold a release.
- **Examples** and stated limits.
- **No compatibility.** The SDK may change in any release.

### Partial

A recipe or a community SDK whose counter passed the shared test once, at a
recorded version, with a **named maintainer**. WasmKeep keeps the recipe in the
docs. It promises no SDK, no tests and no compatibility.

### Unlisted

No counter has passed the shared test, or a recipe was withdrawn. "Should work"
is not a tier.

## How a language moves

| Move | When | How |
| --- | --- | --- |
| Unlisted to Experimental | A counter passes the shared test in CI | A pull request with the SDK or example, and the test |
| Unlisted to Partial | A recipe's counter passes once, and a maintainer is named | A pull request with the recipe and the version |
| Partial to Experimental | Somebody adds the nightly test | A pull request |
| Experimental to Supported | Every criterion holds | The release notes say so |
| Supported to Experimental | A criterion stops holding, without an exception | Announced one minor release before, with the reason |
| Experimental to Partial or Unlisted | Its test has failed for 30 days because of its tools or SDK, with no fix in sight | The release notes say so |
| Partial to Unlisted | It no longer builds, or its maintainer has not answered for 60 days | Removed from the docs, with a note here |
| Any to withdrawn | The maintainer asks, the upstream project is abandoned, or a security problem has no fix | The release notes say so, with the reason |

- A failure that WasmKeep or its CI caused never counts against a language.
- Every minor release checks each language, and none goes unchecked for more
  than a quarter. A security advisory in its tools or runtime, or an upstream
  project that is archived, starts a check at once.
- This policy is reviewed at each minor release and before 1.0. A change to a
  criterion is announced one minor release before it can move a language down.

## Add a language

Open a pull request with the recipe or SDK, a counter that passes the shared
test, the pinned tool versions, and a named maintainer in `CODEOWNERS`. It
enters as Partial, or as Experimental if WasmKeep agrees to run its test every
night.

- Contributions are under the repository's licence.
- The maintainer answers issues and keeps it building. Without an answer for 60
  days, it goes down one tier.
- WasmKeep publishes packages only for the SDKs it maintains.
- To become Supported, it needs a maintainer inside the project.

## Build tools for every language

If you have a component, deploy it: `wasmkeep deploy` checks it.
`wasmkeep build` refuses it, as there is nothing to do.

If you have a WASI 0.1 module, run `wasmkeep build MODULE -o OUT`. The module
must be a **reactor** and already contain the actor's bindings. The command adds
the adapter that WasmKeep pins, then checks the result as a deploy does: its
imports, the compile, and the link against the actor's world. What depends on
the live nodes is checked at the deploy.

When something is wrong, it writes nothing and gives an error with a name, such
as `missing-bindings`, `unresolved-imports` or `deploy-check-failed`. It never:

- adds a stub for something missing, or an export that you did not write;
- wraps a command module (one with `_start`);
- downloads anything: the adapter is in the binary, checked by digest, and its
  version and digest are printed and recorded in the component;
- optimizes the module or adds a virtual filesystem;
- accepts a module that needs garbage collection, exceptions or threads.

A component that passes can be deployed. That is not a tier, nor a statement
about its security.

## How a component is built

A **component** is a WebAssembly binary whose imports and exports have types,
described in WIT. WasmKeep runs components only, never plain core modules. WASI
0.2 is the set of system interfaces it uses. WASI 0.1 is the older one, for core
modules, and an **adapter** converts it.

| Class | What happens | Languages |
| --- | --- | --- |
| **N**, native | The compiler or linker writes a component | Rust, C, C++, Go on TinyGo, C#, Goose |
| **T**, tool | A tool embeds a runtime or wraps the build, and writes the component | TypeScript, Python, standard Go |
| **M**, no WASI | A core module without WASI imports, wrapped by `wasm-tools` | MoonBit |
| **W**, wrapped by WasmKeep | A WASI 0.1 reactor module, converted with the adapter that WasmKeep pins and tests | Zig, D, Blood |
| **A**, wrapped by you | The same, but you choose and run the adapter | Recipes outside WasmKeep's tools |

The class is that of the SDK's own build. Class A allows Experimental at most,
as no test of WasmKeep covers the step.

With an adapter, the language's own standard library has no sockets and no HTTP.
Use the SDK's outbound HTTP, which does not go through the adapter. The adapter
must not be newer than the WASI 0.2 version of the node. One that is pinned by a
release works on that release and on later ones. The adapter never replaces the
bindings.

## WASI 0.3 states

[WASI 0.3](../build/wasi-0-3.md) is experimental in WasmKeep and is not part of
a tier. A Supported language can have none.

| State | Meaning |
| --- | --- |
| **Verified** | A counter built for 0.3 passes in WasmKeep's CI |
| **Upstream** | The tools build 0.3 components; not tried in WasmKeep |
| **Limited** | The tools build them with limits, such as a patched compiler |
| **In progress** | Announced, no usable build yet |
| **None** | The language's bindings have no async |
| **Unknown** | Not determined |

If 0.3 becomes the default at 1.0, components for 0.2 keep running unless that
decision says otherwise, with notice.

## Security

- **Every tier runs in the same sandbox,** with the limits that the node sets. A
  component can do only what its imports allow, and the node checks each one at
  deploy.
- **An embedded runtime is part of your component.** A security fix in CPython,
  QuickJS, StarlingMonkey, or the runtime of Go or .NET needs a rebuild and a
  deploy. Upgrading the server does not patch it. The release notes say when a
  pinned tool or runtime changes for a security reason.
- **Tool versions are pinned** in CI, and tools that download binaries are
  pinned by digest.
- **Licences.** A component that embeds a runtime carries that runtime's
  licence. Check its terms before you distribute the component. A WasmKeep
  release lists the licence of the adapter it bundles.
- **Numbers are measurements,** published with the machine, the versions and the
  command to repeat them. They are not limits: those are set on the node.
