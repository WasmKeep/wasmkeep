# Languages

An actor is a **WebAssembly component** implementing the
[`wasmkeep:actor` world](../crates/wasmkeep-wit/wit/actor.wit): an ordinary
`wasi:http` request handler, plus `on-init`, `on-alarm` and three WebSocket
hooks, with access to its SQLite database, alarms, actor calls and WebSockets.
Any language whose toolchain can produce a WASI 0.2 component can write
actors. WasmKeep runs them directly on Wasmtime, with no JavaScript or other
runtime in between unless the language brings its own.

## Which language to use

WasmKeep runs **WASI 0.2 components** on a server. A language works if its
toolchain can produce a component that implements the `wasmkeep:actor` world.
Most "WebAssembly support" you read about targets the browser instead
(wasm-bindgen, Emscripten, Blazor, Pyodide, Kotlin/Wasm for JS): that is a
different target, and does not make a language usable here.

The tiers, the build classes and the WASI 0.3 states are defined in the
[language support policy](language-support.md). In short:

| Tier | What WasmKeep promises |
| --- | --- |
| **Supported** | A full SDK; the counter, chat room and jobs app pass the shared tests in CI, with pinned tools, on every push to `main` and before every release ([when each runs](language-support.md#supported)); measured numbers; no breaking SDK change without a deprecation. One Supported language is **Recommended**: the one to pick when you have no preference. |
| **Experimental** | A counter passes the shared tests in the same CI job, but something Supported requires is missing; the row says what. No compatibility promise. |
| **Partial / community** | A recipe or community SDK that passed the counter test once, with a named maintainer. Not in WasmKeep's CI. None today. |
| **Unlisted (watch)** | No working actor today; the entry says what blocks it. |

A tier states WasmKeep's promise, not a limit on you: the WIT files and
the build tooling work for any language
([bring your own](#bring-your-own)). "By exception" means the language
misses one criterion for a stated time
([the rule](language-support.md#5-the-tiers)); "embedded runtime" means
the component carries an interpreter or a managed runtime, and is larger.

| Build class | How the component is made |
| --- | --- |
| **N** | The toolchain's native component target |
| **T** | A component-aware tool that embeds a runtime |
| **M** | A core module with no WASI imports, wrapped by `wasm-tools` |
| **W** | A WASI 0.1 module, wrapped by WasmKeep's tooling with the adapter it pins |

### Today

| Language | Tier | Class | How it becomes a component | WASI 0.3 | Why this tier |
| --- | --- | --- | --- | --- | --- |
| **Rust** | Supported (Recommended) | N | `cargo build --target wasm32-wasip2`, [`wasmkeep-sdk`](../crates/wasmkeep-sdk) | Verified: the [counter](../examples/counter-p3) passes the server's 0.3 tests ([below](#wasi-03)) | SDK, examples, [tutorial](tutorials/first-actor.md); 99 KB; 104 µs of CPU per request, 250 KB per resident actor ([measured](benchmarks.md#the-same-counter-in-every-language)); no adapter (WASI 0.2 directly) |
| **TypeScript / JavaScript** | Supported (embedded runtime) | T | [`@wasmkeep/sdk`](../sdks/typescript): esbuild, then componentize-qjs (QuickJS embedded, pre-initialized); or [ComponentizeJS](https://github.com/bytecodealliance/ComponentizeJS) (StarlingMonkey) with `--engine starlingmonkey` ([below](#typescript-on-quickjs)) | QuickJS: upstream (componentize-qjs 0.6; WasmKeep pins 0.5, built sync). StarlingMonkey: in progress | Counter, chat room and [jobs app](../examples/ts-jobs) (KV and queue clients) pass on both engines. QuickJS, the default: 1.7 MB; 230 µs of CPU per request (2.2× Rust) and 741 KB per actor (3×) ([measured](benchmarks.md#the-same-counter-in-every-language)), few Web APIs. StarlingMonkey: Web APIs and 1.5× faster plain JavaScript, for 4.6× the memory per actor ([measured](benchmarks.md#typescript-on-quickjs-against-starlingmonkey)) |
| **Go (TinyGo)** | Supported | N | [Go SDK](../sdks/go); TinyGo 0.45 or newer `-target=wasip2`, which writes a component directly | None | Counter, [chat room](../examples/go-chat-room) and [jobs app](../examples/go-jobs) (KV, queue and workflow clients) pass; 192 KB. 248 µs of CPU per request (2.4× Rust) with a p99 up to 40× its median (the garbage collector), 390 KB per actor ([measured](benchmarks.md#the-same-counter-in-every-language), on the counter before the SDK: the same host calls without the wrapper); see [Go](#go) |
| **Python** | Supported (embedded runtime) | T | [Python SDK](../sdks/python), [componentize-py](https://github.com/bytecodealliance/componentize-py) (CPython embedded) | Upstream (componentize-py 0.26); not tried in WasmKeep | Counter, chat room and [jobs app](../examples/py-jobs) (KV and queue clients) pass, and outbound HTTP (`http.fetch`, `http.fetch_all`) passes the shared fetch tests. 18.7 MB, the largest; 259 µs of CPU per request (2.5× Rust) and 7.8 MB per actor (31×) ([measured](benchmarks.md#the-same-counter-in-every-language)) |
| **C / C++** | Supported | N | [C SDK](../sdks/c) over `wit-bindgen c`; clang and wasi-libc from wasi-sdk's `wasm32-wasip2` target, no adapter | Limited upstream (a `wasm32-wasip3` target; C async bindings in progress) | Counter, [chat room](../examples/c-chat-room) and [jobs app](../examples/c-jobs) (KV and queue clients) pass, and so do the scaling patterns' callers; 63 KB. On the previous link (the WASI 0.1 adapter, 170 KB) it performed like Rust: 110 µs of CPU per request, 244 KB per actor ([measured](benchmarks.md#the-same-counter-in-every-language)); not measured again on this link. Outbound HTTP (`wk_http_fetch`, `wk_http_fetch_all`) passes the shared fetch tests |
| **Zig** | Supported | W | [Zig SDK](../sdks/zig) over the C SDK; the WASI 0.1 adapter | None (its bindings have no async) | Counter, [chat room](../examples/zig-chat-room) and [jobs app](../examples/zig-jobs) (KV and queue clients) pass, and so do the scaling patterns' callers; 30 KB, the smallest. Performs like Rust: 107 µs of CPU per request, 242 KB per actor (with `--stack 1048576`; Zig's 16 MiB default stack takes megabytes more) ([measured](benchmarks.md#the-same-counter-in-every-language)). Outbound HTTP (`wk.fetch`, `wk.fetchAll`, over the C SDK's) passes the shared fetch tests |
| **Go (standard)** | Supported, by exception until 2027-03-10 (embedded runtime) | T | [Go SDK](../sdks/go#standard-go), the same source as on TinyGo; [componentize-go](https://github.com/bytecodealliance/componentize-go) 0.5.4 with Go 1.27 (`scripts/install-standard-go.sh` installs both, pinned) | Limited upstream (async worlds need a patched Go, golang/go#76775) | Counter, [chat room](../examples/go-std-chat-room) and [jobs app](../examples/go-std-jobs) (KV, queue and workflow clients) pass, and outbound HTTP and alarms; 2.75 MB. On a 4-vCPU VM, 526 µs of CPU per request (1.5× Rust, 1.3× TinyGo) and 1.89 MB per actor (7.5× Rust), with a shorter tail than TinyGo ([measured](benchmarks.md#standard-go-against-tinygo-and-rust)); see [standard Go](#standard-go-through-componentize-go). Exception: its nightly case reaches 90 days green on 2027-03-10 |
| **D** | Experimental | W | [D SDK](../sdks/d) over `wit-bindgen d`; LDC (1.43 in CI) with `-betterC`, clang + wasi-libc, the WASI 0.1 adapter | Unknown | Counter, [chat room](../examples/d-chat-room) and [jobs app](../examples/d-jobs) (KV, queue and workflow clients) pass, and so does its outbound HTTP; 88 KB. Missing for Supported: the batch helper for outbound HTTP, and numbers from `bench/run.sh` (see [D](#d)) |
| **MoonBit** | Experimental | M | [MoonBit SDK](../sdks/moonbit) over `wit-bindgen moonbit`; `moon build --target wasm` (MoonBit 0.10.20 in CI), then `wasm-tools component embed --encoding utf16` and `component new` | In progress upstream | Counter, [chat room](../examples/moonbit-chat-room) and [jobs app](../examples/moonbit-jobs) (KV, queue and workflow clients) pass, and so does its outbound HTTP; 49 KB. Missing for Supported: the batch helper, numbers from `bench/run.sh`, and a year without a breaking upstream change (the language is pre-1.0) (see [MoonBit](#moonbit)) |
| **C# / .NET** | Experimental (spike; embedded runtime) | N | [componentize-dotnet](https://github.com/bytecodealliance/componentize-dotnet) 0.8.0-preview with NativeAOT-LLVM, straight on its bindings | In progress upstream | The [counter](../examples/csharp-counter) passes; 929 KB stripped. No SDK or chat room, and no published numbers yet (`bench/run.sh` measures it as `wasmkeep-csharp` when .NET is installed); every tool is preview (see [C#](#c-spike)) |
| **Blood** | Experimental | W | [Blood SDK](../sdks/blood) over the C SDK; Blood 0.0.22 exactly (`scripts/install-blood.sh`, pinned), wasi-sdk, the WASI 0.1 adapter | None (its bindings have no async) | The [counter](../examples/blood-counter) passes, and so does its outbound HTTP, nightly; 70 KB. Missing for Supported: a chat room and a jobs app, WebSockets, actor calls, the batch helper and the pattern clients in its SDK, numbers from `bench/run.sh`, and a stable language: Blood is early pre-alpha, with known gaps in its ownership checker (see [Blood](#blood)) |
| **Goose** | Experimental | N | [Goose SDK](../sdks/goose) over the C SDK; Goose v2026.6 exactly (`scripts/install-goose.sh`, pinned) writes C, which wasi-sdk links for `wasm32-wasip2`, no adapter | None (its bindings have no async) | The [counter](../examples/goose-counter) passes, and so does its outbound HTTP, nightly; 75 KB. An array that outgrows its reservation (4 MB unless you set it) ends the event with a 500. Missing for Supported: a chat room and a jobs app, WebSockets, actor calls, the batch helper and the pattern clients in its SDK, and numbers from `bench/run.sh` (see [Goose](#goose)) |

### What the experimental SDKs lack

Look here before you begin with one of them. The rest of the interface is in each, with the names of its
README, and what they have answers as the others do ([below](#the-same-in-every-language)). For the
Supported languages, the [API reference](reference/api.md) says what each has.

| | D | MoonBit | Blood | Goose | C# |
| --- | --- | --- | --- | --- | --- |
| An SDK | Yes | Yes | Yes | Yes | None: the generated bindings |
| WebSockets | Yes | Yes | None | None | - |
| Calls to other actors | One at a time | One at a time | None | None | - |
| Deleting the actor | Yes | Yes | The durable delete only | The durable delete only | - |
| Requests out | One at a time | One at a time | One at a time | One at a time | - |
| Key-value, queue and workflow clients | Yes | Yes | None | None | - |
| [Files](files.md) | None | None | None | None | - |
| [PostgreSQL, MySQL, Redis, NATS](connections.md) | None | None | None | None | - |
| Sharded maps, directories, counting trees | None | None | None | None | - |
| The [database](database.md), big rooms, typed clients, fronts | None | None | None | None | - |

What an SDK lacks can still be called: it is all in the
[WIT files](../crates/wasmkeep-wit/wit/actor.wit), and each of these SDKs is built on bindings generated
from them. There is no date for these.

### WASI 0.3

WASI 0.3 is not a tier: it is an opt-in world, and each language has a
state in the table above
([what the states mean](language-support.md#6-wasi-03-status-a-separate-column)).
Today only Rust is verified: `cargo build --target wasm32-wasip2` with `wit-bindgen` (its `async` features) on the [`wasmkeep:wasi3/actor` world](../crates/wasmkeep-wit/wasi3), no SDK helpers yet ([WASI 0.3](wasi-0-3.md)). The [counter](../examples/counter-p3) passes the server's WASI 0.3 tests in CI, beside a 0.2 counter; not the shared language tests, and no numbers from `bench/run.sh`. Runs only on a node started with `--experimental-wasi-0-3` (or `wasmkeep dev --experimental-wasi-0-3`): Wasmtime calls its 0.3 support experimental, so it is for code you trust. No other language yet: each follows as its tools build a 0.3 component.

### Getting an SDK

Each SDK has the version of the server it is released with
([versions](#versions)); here for `0.27.0`.

| Language | Get it | Build an actor |
| --- | --- | --- |
| Rust | `cargo add wasmkeep-sdk` (crates.io) | `cargo build --release --target wasm32-wasip2` ([tutorial](tutorials/first-actor.md)) |
| TypeScript / JavaScript | `npm install @wasmkeep/sdk` (npm) | `npx wasmkeep-ts build src/index.ts -o actor.wasm` ([README](../sdks/typescript/README.md)) |
| Python | `pip install wasmkeep` (PyPI) | `python -m wasmkeep build app -o actor.wasm` ([README](../sdks/python/README.md)) |
| Go (TinyGo) | `go get github.com/wasmkeep/wasmkeep/sdks/go@v0.27.0` (a module of this repository) | `tinygo build -target=wasip2`, with the WIT the module ships ([README](../sdks/go/README.md#install)) |
| C / C++ | `wasmkeep-c-sdk-0.27.0.tar.gz`, a file of the [release](https://github.com/WasmKeep/wasmkeep/releases/tag/v0.27.0) | The build command in the archive's README ([C SDK](../sdks/c/README.md)) |
| Zig | `wasmkeep-zig-sdk-0.27.0.tar.gz`, a file of the release | The build command in the archive's README ([Zig SDK](../sdks/zig/README.md)) |
| Go (standard) | The same module as Go (TinyGo) | `componentize-go build` in the app's directory ([README](../sdks/go/README.md#standard-go)) |
| D, MoonBit, C#, Blood, Goose | The repository's source at the release's tag | Each example's `build.sh` |

**Fronts** (an app's stateless `wasi:http` component, the
`wasmkeep:actor/front` world, [ADR 0023](adr/0023-the-front.md)): Rust
(the `front` module of `wasmkeep-sdk`, without its default `actor`
feature), TypeScript (`@wasmkeep/sdk/front`, `wasmkeep-ts build
--world front`), Python (`wasmkeep.Front`, `python -m wasmkeep build APP
--world front`), Go (`wasmkeep.ServeFront`), C (`wasmkeep_front.h`) and Zig (`wk.front`), with the `caller`, `host`, `scheme` and `unavailable`
helpers; see the [Rust](../crates/wasmkeep-sdk/README.md#writing-a-front),
[TypeScript](../sdks/typescript/README.md#writing-a-front),
[Python](../sdks/python/README.md#writing-a-front),
[Go](../sdks/go/README.md#writing-a-front),
[C](../sdks/c/README.md#writing-a-front) and
[Zig](../sdks/zig/README.md#writing-a-front) READMEs,
[`examples/todo-front`](../examples/todo-front), and
[which language to take](#which-language-for-a-front). D and
MoonBit build actors only. Any plain
`wasi:http` component is a front too, without the SDK.

**Several calls at once** (`calls.call-many`,
[ADR 0025](adr/0025-calling-several-actors-at-once.md)): Rust
(`calls::call_many`), TypeScript (`actors.callMany`), Python
(`actors.call_many`), Go (`wasmkeep.CallMany`), C
(`wk_call_many`) and Zig (`wk.callMany`), from actors and fronts. D and MoonBit call
one actor at a time.

**Typed actor clients and structured errors**: TypeScript
(`@wasmkeep/sdk/contracts`, `actorClient()`) describes an actor's operations
once and checks every input and answer at run time; Rust has the same
clients through the `contract!` macro (`client` feature of `wasmkeep-sdk`),
and both share an opt-in error envelope for HTTP failures
(`wasmkeep_sdk::problem`). See
[typed clients](typed-clients.md).

The release's files are signed:
[check a download](deploy/single-node.md#1-install-the-binary).

### Several outbound requests at once

A handler is synchronous: one outbound request waits for its answer
before the next one starts. Goroutines do not change that on TinyGo
(tried on 0.43): they share the one thread a waiting request blocks.
StarlingMonkey's own `fetch` returns promises a synchronous handler
cannot await: the requests go out, and their answers are lost when the
handler returns.

A batch helper in the SDK starts every request of a list, then waits for
them together on `wasi:io/poll`, reading each response and body as it
comes: the batch takes about as long as its slowest request rather than
the sum. Request bodies are written one after the other. Past the host's
16 open requests per actor, the rest start as earlier ones finish. Each
result is what a single fetch gives, in input order, and one failure
does not fail the others. `fetch_langs` checks each helper against the
same requests sent one at a time, and that the server has its requests
open together.

| Language | Several outbound requests at once |
| --- | --- |
| Rust | `http::fetch_all` |
| TypeScript (both engines) | `http.fetchAll` |
| Go (TinyGo) | `FetchAll` |
| Python | `http.fetch_all` |
| D, MoonBit, Blood, Goose | One request at a time (`fetchUrl`, `fetch_url`, `fetch`, `try_fetch`); no batch helper yet |
| C, Zig | `wk_http_fetch_all`, `wk.fetchAll` |

### A database kept by one actor

The database pattern ([guide](database.md),
[ADR 0029](adr/0029-a-database-client-as-an-sdk-pattern.md)) has a
handler (the class that owns the tables, with its migrations) and a
client. Both speak one JSON format, byte for byte the same in every SDK
that has it, and `db_langs` runs every client against a real handler.

| Language | Database handler | Database client |
| --- | --- | --- |
| Rust | `db::handle`, `db::migrate` | `db::Client` |
| TypeScript (both engines) | Not planned: `db.wasm` | `db.Client` |
| Any | `db.wasm` of a release, from 0.21 | |
| Python | Not planned | `db.Client` |
| Go (TinyGo and standard) | Not planned | `db.New` |
| C (`wasmkeep_db.c` in the build) | Not planned | `wk_db_query`, `wk_db_exec`, `wk_db_batch`, `wk_db_read` |
| Zig (the same) | Not planned | `wk.db.Client` |
| D, MoonBit | Not planned | `actors.call` with the [format](adr/0029-a-database-client-as-an-sdk-pattern.md#the-wire-format) |

### Next, in order

1. **The batch helper for D and MoonBit**
   ([several outbound requests at once](#several-outbound-requests-at-once)).
2. **Go (TinyGo) bindings** on a maintained generator.
3. **Numbers** from `bench/run.sh` for D and MoonBit.
4. **A C# SDK** on the bindings the [spike](#c-spike) uses.

**Recipes** through the C SDK, the way Zig does: Nim (which compiles to C)
and Odin should work (C-sized components); Swift and Haskell are possible
with more effort (no bindings generator, larger runtimes). None has been
built, so they are unlisted until a counter passes
([how a recipe enters](language-support.md#8-community-sdks-and-recipes)).

### Unlisted (watch)

No supported way today. Rows were checked on 2026-12-15, except
AssemblyScript, Lua and Javy, carried over from earlier checks, and Rattle,
looked at on 2026-12-24.

| Language | What blocks it | What would unblock it |
| --- | --- | --- |
| Nim, Odin, Haskell | Nobody has built a counter. Nim compiles to C; Odin (LLVM) and Haskell (a WASI 0.1 backend) would call the C bindings through their foreign-function interface | A counter that passes the shared test, with a maintainer |
| [Rattle](https://github.com/anthropics/rattle) | Its compiler and its proofs target x86-64 Linux only, and its authors call it a research preview that is not maintained. WebAssembly exists in [a community fork](https://github.com/davesnx/rattle-wasm) that builds without the proofs, for JavaScript hosts. Read on 2026-12-24, not tried | A maintained WebAssembly target that can import and export functions as a component needs |
| Kotlin | Kotlin 2.4 has experimental component support, but its sample builds a WASI 0.1 module with the adapter, on a forked bindings generator, and it compiles to garbage-collected Wasm with exceptions | JetBrains shipping WASI 0.2 with an upstream generator, and WasmKeep enabling Wasm GC |
| Java | No maintained path to a component: TeaVM removed its WASI backend, `wit-bindgen` removed its Java generator, GraalVM's Wasm output targets browsers and Node | A maintained compiler and bindings generator |
| Scala, OCaml | Compile to garbage-collected Wasm; WasmKeep's Wasmtime is built without Wasm GC, and the component model cannot pass GC data yet | Enabling Wasm GC in WasmKeep (its own decision: an ADR, benchmarks, pool sizing) |
| Swift | Stable WASI 0.1 SDK, but no WIT bindings generator for imports | A Swift `wit-bindgen` backend |
| AssemblyScript | Its maintainers reject the component model | — |
| Ruby | No bindings generator; very large runtime | A `componentize-rb` |
| PHP | The interpreter runs on WASI 0.1 as a CGI-style module (one script per request), not as a component; no bindings generator, so PHP cannot call storage or export the actor's hooks | A `componentize-php` (the interpreter as a library, `wit-dylib` glue, pre-initialization), the route `componentize-py` takes for Python |
| Grain, Crystal | No component support | Upstream work |
| Lua (via `wit-dylib`) | Cannot export interface functions yet (our world needs `incoming-handler`), and needs Wasm exceptions | Upstream `wit-dylib` progress, Wasm GC/exceptions in WasmKeep |
| JavaScript via Javy | Produces core modules, not components | Use [TypeScript on QuickJS](#typescript-on-quickjs) instead |

## The same in every language

Each SDK gives the same answers, whatever the language: one script of requests, with one expected
answer each, is asked of an actor in every language (`crates/wasmkeep-server/tests/languages.rs`).

Among them:

- An actor without a WebSocket hook refuses the connection. One with only a hook for messages accepts
  it. (Rust cannot tell a hook left out from one that does nothing: there, accept it in
  `on_websocket_open`.)
- A handler that fails answers `500` with `actor error`; what failed is in the log only.
- A response has one content type, the app's own when it gives one. A header that the host refuses is
  left out and logged, and the others are sent.
- A header that came more than once reads as its first value, in a request, in the answer of another
  actor and in that of a server. Each SDK also has all of them.
- A WebSocket message that was not queued has a reason: the connection is gone, or its client reads too
  slowly. Broadcasts skip both.
- The clients of the patterns give each error one kind and one text. `refused` means that the request was
  not carried out; `call` that it may have been.
- A listing of a sharded map asks 16 shards at once, and the map's client says which shard answered a
  request, and under which version of the map.
- After a `flush` or a durable delete that worked, what it covers survives the loss of the node; the error
  says when that is not known ([what saved means](what-saved-means.md#flush-earlier-commits)). A test
  kills the node and reads on another one, in each language.
- Files are written under the same conditions, and refused with the same kinds: `conflict` when the
  condition did not hold, `unavailable` when it is not known whether the write landed
  ([files](files.md#writing-over-a-file)). Not in D and MoonBit.
- PostgreSQL, MySQL, Redis and NATS ([connections](connections.md)) give the same values, and each error
  the same kind, text and answer to "may it have run?" and "is it safe to run again?". Not in D and
  MoonBit.
- The client of a [big room](designing-for-hot-actors.md#use-the-reconnecting-room-for-one-ordered-stream)
  publishes and reads the history with the same bytes and errors. Not in D and MoonBit; the front that
  lets browsers join is in any of them.
- Who sent a request is the app's front, another actor by its address, or outside. What a client says of
  itself in the caller's header never counts: the node takes it away, and a value the node would not send
  is outside. Not in D and MoonBit.
- An integer read by a query (`query_int`) is an error when the query failed or gave no row, never 0.
- A timeout or a limit of 0 for a request out is the default: 10 s, and 16 MiB of the answer. An expiry
  of 0 for a key is an expiry: at once.

Not every SDK has everything yet. What Rust, TypeScript, Python, Go, C or Zig lacks although another of
them has it is in [one list](reference/api.md#what-an-sdk-does-not-have), each with its issue or the reason
why it is not planned. CI fails when a host function, a module or a shared test file of one SDK is missing
in another and is not in that list. It does not compare the functions inside a module that both have, but for
those in the [tables of the clients](reference/api.md#the-clients). D and MoonBit have less:
their rows in [the table](#which-language-to-use) say what.

### Random numbers, and what a build freezes

TypeScript and Python components are a snapshot: the build runs the code at the top of your modules,
and every instance (each actor, each request of a front) starts from what it left. A number that is
drawn there, the time, or an identifier made there is the same in all of them until the next build.
**Draw and read the clock inside a handler.** The other languages take no snapshot: the top of a
program runs when an instance starts.

| Language | For ids, tokens and secrets | Two instances draw the same from |
| --- | --- | --- |
| Rust | `getrandom`, `rand::rng()`, `uuid` | - |
| TypeScript | `crypto.randomUUID()`, `crypto.getRandomValues()` (on QuickJS from 0.20.1) | `Math.random()` on QuickJS before 0.20.1: **all of it, everywhere**. From 0.20.1 only what the top of a module drew |
| Python | `secrets`, `uuid.uuid4()`, `os.urandom()` | A `random.Random()` made at the top of a module. `random.random()` and the like are right. `hash()` of a text is the same in every instance too |
| Go, both compilers | `crypto/rand` | - |
| C | `arc4random()`, `getentropy()` | `rand()` without `srand()`: C defines it so |
| Zig | C's `arc4random()` | A generator to which you give a fixed seed |
| D | C's `arc4random()` | `rand()`, as in C |
| MoonBit | `wasi:random` (`@random.get_random_u64()`) | `Rand::chacha8()` of the core library, whose seed is fixed |

`Math.random()` and Python's `random` are for sampling, spreading and waiting, never for a secret, in
any engine. A test asks two instances of each of these languages for numbers from the sources in the
second column (in Rust from the seeds of the standard hash maps), and from `Math.random()`, Python's `random` and Go's `math/rand`. Not tried: C#, Blood
and Goose.

## Which language for a front

A front ([concepts](concepts.md#the-front)) can be written in Rust, TypeScript, Python,
Go, C or Zig, and calls actors in any language. Each request gets a new instance of it,
so what a language needs to start is paid on **every** request, where an actor pays
it once and stays:

| The todo app's front | CPU for each request, answered alone | CPU, signed in, with a call to an actor | Component |
| --- | --- | --- | --- |
| Rust | 0.02 ms | 0.02 ms | 0.1 MB |
| C | 0.02 ms | 0.03 ms | 0.1 MB |
| Zig | 0.04 ms | 0.04 ms | 0.2 MB |
| TypeScript (QuickJS, the default) | 0.3 ms | 0.4 ms | 1.8 MB |
| Go (standard) | 0.6 ms | 0.5 ms | 4.9 MB |
| TypeScript (StarlingMonkey) | 0.7 ms | 1.1 ms | 13.3 MB |
| Python | 1.5 ms | 1.9 ms | 18.7 MB |

Means of 3,000 requests, one after another, on an AMD Ryzen 9 7950X that did other
work too ([the file](../bench/results/2026-12-26-0b0d24d2-fronts.csv),
[how to run it](../bench/README.md)). A second run was within a third of these.
TinyGo is not measured yet.

- **Rust**, **C** or **Zig** for a busy front: what it takes to start cannot be seen.
- **TypeScript** on QuickJS, or **Go**, for most: some two thousand requests a second
  for each core, by the CPU alone.
- **Python** for a small app whose front and actors you want in one language: a few
  hundred requests a second for each core. Nothing of it comes near the 50 ms of CPU
  that a request may take.

A front mostly routes and checks who asks, so it is short, and it is easy to write
again in another language: the actors and their data stay. The same todo app's
front is there [in Rust](../examples/todo-front/front),
[in TypeScript](../examples/ts-todo-front), [in Python](../examples/py-todo-front),
[in Go](../examples/go-todo-front), [in C](../examples/c-todo-front) and
[in Zig](../examples/zig-todo-front).

## Component sizes

The same counter, as built by each example's `build.sh` (sizes on disk; see
[benchmarks](benchmarks.md) for speed and memory):

| Language | Component |
| --- | --- |
| Zig | 30 KB |
| MoonBit | 49 KB |
| C | 63 KB |
| Blood | 70 KB |
| Goose | 75 KB |
| D | 88 KB |
| Rust | 99 KB |
| Go (TinyGo) | 192 KB |
| C# | 929 KB (NativeAOT, debug sections stripped) |
| TypeScript | 1.7 MB (QuickJS engine, the default) |
| Go (standard) | 2.75 MB (componentize-go; Go's runtime) |
| TypeScript on StarlingMonkey | 13.4 MB (StarlingMonkey JS engine) |
| Python | 18.7 MB (CPython) |

## TypeScript on QuickJS

QuickJS is the default engine
([ADR 0018](adr/0018-quickjs-the-default-typescript-engine.md)):
`wasmkeep-ts build` (`npm run build` in the TypeScript examples) uses
[componentize-qjs](https://github.com/andreiltd/componentize-qjs) 0.5.0,
which the pinned jco 1.43.0 already ships: the
[QuickJS-ng](https://github.com/quickjs-ng/quickjs) engine, pre-initialized
with your bundle, built without component-model async (WasmKeep's hooks are
synchronous). `wasmkeep-ts build --engine starlingmonkey`
(`npm run build:starlingmonkey`) builds the same source with ComponentizeJS
and StarlingMonkey instead.

The counter, the chat room and the jobs app pass the same tests on both
engines (`crates/wasmkeep-server/tests/languages.rs`, `tests/chat.rs`,
`tests/jobs_langs.rs`). Measured on one machine
([benchmarks](benchmarks.md#typescript-on-quickjs-against-starlingmonkey)),
QuickJS against StarlingMonkey: 1.7 MB instead of 13.4 MB, 741 KB of
memory per resident actor instead of 3.4 MB, and 230 µs of CPU per request
instead of 368 µs on the counter; but 5.8 ms instead of 3.8 ms on plain
JavaScript work.

Choose StarlingMonkey when the code (or an npm package it uses) needs the
Web APIs below, or spends milliseconds computing in JavaScript per event.

What does not work, or works differently, on QuickJS:

- **Fewer Web APIs.** QuickJS has no `URL`, `URLSearchParams`, `fetch`, `Headers`, `Request`,
  `Response`, streams, `Blob`, `AbortController`, `setTimeout` or
  `structuredClone`; StarlingMonkey has all of these. Neither has `Intl`.
  Code or npm packages that use them fail at build time (during
  pre-initialization) or when called, with an error that names
  `--engine starlingmonkey`. They are not stubbed, so libraries that test
  `typeof fetch` still pick their fallback. QuickJS does have `atob`,
  `btoa`, `queueMicrotask`, `performance` and `WeakRef`. For outbound
  HTTP on either engine, the SDK has `http.fetch`: synchronous, as
  handlers are (StarlingMonkey's own `fetch` returns a promise a handler
  cannot await), and `http.fetchAll` for
  [several at once](#several-outbound-requests-at-once).
- **`console` comes from the SDK**, writing one line per call to stdout
  (`log`, `info`, `debug`) or stderr (`warn`, `error`), as StarlingMonkey's
  does; objects are shown as JSON. WasmKeep logs both
  ([what actors print](monitoring.md#what-actors-print)).
- **`crypto` is two functions, from the SDK,** `getRandomValues` and `randomUUID`, with the host's
  randomness; there is no `crypto.subtle`. `Math.random` is the SDK's too, seeded by the host in each
  instance ([why](#random-numbers-and-what-a-build-freezes)). It takes about 0.5 µs, the engine's own
  0.05.
- **`TextEncoder` and `TextDecoder` come from the SDK**, UTF-8 only and
  without streaming `decode`. The SDK installs them when the engine lacks
  them, so the same code runs on both engines.
- **A WIT `none` is `null`, not `undefined`.** The SDK's `env.get` and
  `alarms.get` return `undefined` on both engines; code that imports
  `wasmkeep:*` or `wasi:*` interfaces directly sees `null`.
- **Slower JavaScript.** Neither engine has a JIT, and QuickJS's
  interpreter is slower: 5.8 ms against 3.8 ms for the same plain
  JavaScript work ([measured](benchmarks.md#typescript-on-quickjs-against-starlingmonkey)).
  The counter spends little time in JavaScript, so there QuickJS wins on
  instantiation and the host.

## Go

TinyGo's `wasip2` target writes a component directly, against a WIT world
it is given. The [Go SDK](../sdks/go) is a `wasmkeep` package over the
bindings `wit-bindgen go` generates, the same generator standard Go's
build uses (committed in the module, so an app needs only TinyGo; their
runtime support is a patched copy the module carries, since upstream's
does not build with TinyGo): an `Actor` of optional hooks, `Exec`, `Query` and
`Rows`, alarms, `Call`, WebSockets, `Env`, `Self` and a synchronous
`Fetch` (and `FetchAll`, several at once), plus the [key-value, queue](kv-and-queues.md#go) and
[workflow](workflows.md#go) clients. TinyGo's runtime imports
`wasi:filesystem` whether or not the program uses it, so the module's
`wit/` adds those imports to the actor world (`actor-tinygo`); the host
provides them inert (no directories).

An app adds the module with `go get
github.com/wasmkeep/wasmkeep/sdks/go@v0.27.0`: the module carries the
server's version number; see the SDK's
[Install](../sdks/go/README.md#install).

The [counter](../examples/go-counter), [chat room](../examples/go-chat-room)
and [jobs app](../examples/go-jobs) pass the shared tests, and
`fetch_langs` checks `Fetch` and `FetchAll` against the Rust SDK's
`http::fetch` and `http::fetch_all`.
Trade-offs:

- **A garbage collector.** TinyGo's runs inside the request: the
  counter's p99 is 10× (reads) to 40× (writes) its median, against under
  1.5× for Rust ([measured](benchmarks.md#the-same-counter-in-every-language)).
  Allocating less per event shortens it.
- **TinyGo, not Go.** TinyGo compiles most of the standard library, not
  all of it (its documentation lists which packages build); the SDK keeps
  to packages it handles well (no `fmt` or reflection).
- **Size.** 192 KB for the counter, about twice Rust's;
  `strconv`'s number parsing alone adds about 50 KB, so the SDK reads
  integers from SQLite without it.
- **What the host writes is copied.** Strings, lists and rows the host
  returns are copied into memory the collector owns, and the host's
  allocation is freed (`sdks/go/internal/wit/README.md`): reading a large
  result briefly takes twice its size.

### Standard Go, through componentize-go

Standard Go (not TinyGo) builds actors through
[componentize-go](https://github.com/bytecodealliance/componentize-go)
0.5.4 with Go 1.27, on the [Go SDK](../sdks/go/README.md#standard-go):
the counter, chat room and jobs app of TinyGo, unchanged, pass the same
tests as on TinyGo ([`go-std-counter`](../examples/go-std-counter),
[`go-std-chat-room`](../examples/go-std-chat-room),
[`go-std-jobs`](../examples/go-std-jobs)), and `Fetch` and `FetchAll`
give the same answers as on TinyGo (`fetch_langs.rs`). Go's runtime
assumes it owns all linear memory past its data while the WASI 0.1
adapter needs memory before Go starts, which blocked an earlier attempt;
with componentize-go it does not show: the component instantiates,
survives hibernation and restarts.

What works:

- **The SDK's whole API**, and its `kv`, `queue` and `workflow` clients:
  a build constraint (`wasip1 && !tinygo`) makes the `wasmkeep` package
  wrap the bindings componentize-go generates (committed in the module)
  instead of TinyGo's. The module's `componentize-go.toml` names the
  world and its WIT, so an app builds with `componentize-go build` alone.
- **Go's own compiler and runtime**, not TinyGo's subset of them: what
  builds with `go build` for `wasip1` builds here.

Trade-offs, measured on one 4-vCPU cloud VM in one run with TinyGo (on
its earlier `wit-bindgen-go` bindings) and Rust
([benchmarks](benchmarks.md#standard-go-against-tinygo-and-rust)):

- **Memory.** 1.89 MB per resident actor, 7.5× Rust's and 5× TinyGo's:
  each actor carries Go's runtime and heap.
- **CPU.** 526 µs per request, 1.5× Rust's and 1.3× TinyGo's, but a
  shorter tail than TinyGo: reads at p99 in 1.0 ms against 1.9 ms.
- **Size and start.** 2.75 MB, most of it Go's runtime (stripping custom
  sections saves under 3%), against 116 KB on TinyGo in the same run
  (192 KB since the TinyGo SDK moved to `wit-bindgen go` and frees what
  the host writes); the node's first compile of it takes about 1.4 s, a
  new actor's first request 4.1 ms.
- **Rough edges.** The build needs `-buildvcs=false` inside a git
  checkout. Installed with `go install`, componentize-go downloads its
  own binary from its GitHub release on first use, unchecked;
  `scripts/install-standard-go.sh` installs it checked by SHA-256, as CI
  does.
- **WASI 0.3.** componentize-go builds async worlds only with a patched
  Go (golang/go#76775, `runtime.wasiOnIdle`, not in a Go release), which
  it downloads for them; WasmKeep's 0.2 world needs none.

It is Supported by exception until 2027-03-10, when its nightly case
(the chat room and jobs app entered it on 2026-12-10) reaches the 90 green
days the [policy](language-support.md#5-the-tiers) asks for.

## D

LDC compiles D with `-betterC` (no garbage collector, no D runtime, no
exceptions) to objects for `wasm32-unknown-wasi`; clang links them
against wasi-libc as a reactor, and the WASI 0.1 adapter makes the
component, as for C. `wit-bindgen d` generates the bindings, and the
[D SDK](../sdks/d) wraps them: a struct of static hooks exported with
`mixin Actor!S`, `exec`, `query` and `Rows` with parameters as plain D
arguments, alarms, `call`, WebSockets, `env`, `self` and outbound HTTP
(`fetchUrl`), with the [key-value, queue](kv-and-queues.md#d) and
[workflow](workflows.md#d) clients beside it. Without a
garbage collector, everything the SDK returns lives until the event ends
and is freed then.

The [counter](../examples/d-counter), [chat room](../examples/d-chat-room)
and [jobs app](../examples/d-jobs) pass the shared tests, and `fetchUrl`
gives the Rust SDK's answers. D stays experimental until `bench/run.sh`
measures it and the SDK has the batch helper. `-betterC` also means no D standard library parts that need the
runtime (most of Phobos): text is built with `reply`'s printf formats or
arena memory.

## MoonBit

`wit-bindgen moonbit` generates the bindings as a MoonBit module whose
world package declares the hooks (`declare pub fn on_init`, ...); the
[MoonBit SDK](../sdks/moonbit)'s `build.sh` adds the SDK package, the app
package and a small glue file that implements those declarations by
calling the app's `actor` (an `@wasmkeep.Actor` of optional hooks). `moon
build --target wasm` makes a core module with no WASI imports of its own,
and `wasm-tools` makes the component, with UTF-16 strings (MoonBit's).
The SDK wraps storage (`exec`, `query`, `Rows`), alarms, `call`,
WebSockets, `env`, `self_address` and outbound HTTP (`fetch_url`), and has
the [key-value, queue](kv-and-queues.md#moonbit) and
[workflow](workflows.md#moonbit) clients; failures are MoonBit errors
(`Failure`), raised from the SDK and caught at the hooks.

The [counter](../examples/moonbit-counter),
[chat room](../examples/moonbit-chat-room) and
[jobs app](../examples/moonbit-jobs) pass the shared tests, and
`fetch_url` gives the Rust SDK's answers. MoonBit stays experimental: the
language is pre-1.0 (its string layout changed in 2026, so the compiler,
core library and `wit-bindgen` are pinned together), and `bench/run.sh`
does not measure it yet. MoonBit's servers
publish versions by their compiler version (`0.10.20+65efd5b93`, as
`moon version --all` prints it), not by `moon`'s dated version; CI pins
that one, checked by SHA-256.

## C# (spike)

C# can produce a WasmKeep actor today. The
[counter](../examples/csharp-counter) is built with componentize-dotnet
0.8.0-preview00011 and NativeAOT-LLVM 10.0.0-rc.1 on the .NET 10 SDK, and
passes the same counter contract as Rust; CI builds it.

What works:

- **The whole world.** componentize-dotnet runs `wit-bindgen c-sharp` on
  [`crates/wasmkeep-wit/wit`](../crates/wasmkeep-wit/wit) at every build;
  the app implements two generated interfaces (`IActorWorldExports` for
  the five hooks, `IIncomingHandlerExports` for requests) and calls the
  imports as static methods (`IStorageImports.Exec`, ...).
- **One build command.** `build.sh` runs `dotnet build`, which restores
  the compiler and the tools it needs and writes a WASI 0.2 component
  directly; no adapter.
- **Pinned inputs.** `packages.lock.json` pins every NuGet package by
  content hash, and CI restores in locked mode. `build.sh` hands the
  compiler the wasi-sdk 29 that `scripts/install-wasi-sdk.sh` checks by
  SHA-256 (or `WASI_SDK`); a bare `dotnet build` would let
  componentize-dotnet download one with no checksum.
- **Memory per actor.** `Counter.csproj` sets a smaller GC segment
  (`--runtimeopt:GCSegmentSize`): at the default, the garbage collector's
  first segment stays resident in every instance, and each resident actor
  held several times the memory. `bench/compare` showed no throughput cost.
- **Errors as exceptions.** A WIT error result is thrown as a
  `WitException`; a hook fails its event by throwing
  `WitException<string>`.

What is missing:

- **Everything is preview.** The compiler comes from Microsoft's
  dotnet-experimental feed (a release candidate), the packages are
  previews, and the first restore is about 800 MB.
- **No macOS.** At the version componentize-dotnet uses, the
  NativeAOT-LLVM compiler is published for Linux (x64 and arm64) and
  Windows x64; the macOS packages on the feed are years older, and
  `Counter.csproj` names the Linux x64 one.
- **An older filesystem import.** The component imports
  `wasi:filesystem@0.2.6` where the world has 0.2.12, so
  `wasm-tools component targets` rejects it; WasmKeep links the imports
  semver-compatibly and runs it.
- **No SDK.** The code names generated types in full
  (`ActorWorld.wit.Imports.wasi.http.v0_2_12.ITypesImports.OutgoingResponse`)
  and does its own HTTP plumbing; an SDK on the bindings, the chat room
  and published numbers from `bench/run.sh` come before a tier above
  experimental.
- **Size.** 2.5 MB as built, 929 KB with its debug sections stripped
  (`wasm-tools strip --all`, which `build.sh` runs): NativeAOT compiles
  the runtime and the garbage collector in.

## Blood

[Blood](https://github.com/anomalyco/blood) compiles to a WASI 0.1 module and
links C, so the [Blood SDK](../sdks/blood) goes through the C SDK, as Zig's
does; a small C file between the two ([`flat.c`](../sdks/c/flat/flat.c),
which Goose shares) passes only numbers and byte slices.
The SDK has storage, the alarm, the actor's address, `env` and outbound HTTP
(`fetch`). Its [README](../sdks/blood/README.md) starts from nothing and
lists the traps.

The [counter](../examples/blood-counter) passes the shared test and `fetch`
gives the Rust SDK's answers, in a nightly job of their own. Use it to try
the language, not for data you need to keep: Blood is early pre-alpha, a new
release comes every day or so and may break your code, and its authors say
the ownership checker still accepts some unsafe programs. Such a bug can
damage the data of the actor it runs in, but not another actor's nor the
node's: each has its own WebAssembly sandbox.

## Goose

[Goose](https://github.com/aardappel/goose) writes a program as one C file.
The [Goose SDK](../sdks/goose) links it with the C SDK for `wasm32-wasip2`, as
a C actor, with small stand-ins for the system calls its runtime expects
(memory mapping, signals, `setjmp`). The SDK has storage, the alarm, the
actor's address, `env` and outbound HTTP (`try_fetch`). Its
[README](../sdks/goose/README.md) starts from nothing.

The [counter](../examples/goose-counter) passes the shared test and
`try_fetch` gives the Rust SDK's answers, in a nightly job of their own.

Goose keeps growing data on a few stacks of a fixed size, 4 MB each in an
actor unless you set `GOOSE_STACK`, and counts on a protected memory page to
stop one that outgrows it. WebAssembly has no such page, so the SDK's build
checks every write of the program instead: the event ends with a 500 before
anything outside the stack is written, and the nightly tests every way we
know to get there. The check is made for the C that this one version of Goose
writes. Should it miss a case, that actor's own data could be damaged, not
another actor's, another app's or the node's. Choose a `GOOSE_STACK` above
your largest array, and limit what a request can make the actor hold.

## Versions

The SDKs carry the server's version: one number for the `wasmkeep` binary,
the Rust crate and every other SDK manifest, changed together. Use the SDK
with the same version as the server you run: other pairings are not
tested.

Every release so far targets `wasmkeep:actor@0.2.0`. That one SDK version
was also `0.2.0` is a coincidence.

The WIT package version is another number: it is the version of the
interface between a component and the host
([`actor.wit`](../crates/wasmkeep-wit/wit/actor.wit)), and changes only when
what it already has changes. An addition keeps it, and a component built
before the addition links as it did. A component that imports an addition
needs a node that has it. TypeScript and Python components import the
whole `storage` interface, so they import a new storage function even when
they never call it; Rust, Go, C and Zig components import only what they
call.

`wasmkeep deploy` checks this before it writes anything: it reads each
component of the version, and refuses one that imports what a live node of
the app does not have, naming that node. Upgrade every node of the app,
then deploy. What the check cannot see is in
[cluster](cluster-upgrades.md#rolling-upgrades-and-new-storage-functions).

`wasmkeep new` writes Rust, TypeScript, Python and Go
projects, pinned to its own version
([Starting a project](tutorials/first-actor.md#starting-a-project-with-wasmkeep-new));
C, Zig and the experimental languages start from their examples.
Its templates name the version by a placeholder, so they are not in the
list below.

`scripts/check-versions.py` (run by `./scripts/check.sh` and CI) fails when a
manifest it lists has another version than the workspace's in `Cargo.toml`;
an SDK that gains a manifest with a version is added to that list. The C
SDK's is `WASMKEEP_SDK_VERSION` in `wasmkeep.h`, the Zig SDK's `version` in
`wasmkeep.zig`; a release carries both SDKs as archives of that version
(`wasmkeep-c-sdk-<version>.tar.gz`, `wasmkeep-zig-sdk-<version>.tar.gz`).

### The SDKs' own tables

The patterns (the key-value store, the queue, workflows, rooms, the
directory, shards, aggregation, the `db` migrations) keep their rows in
tables of their own, named `wasmkeep_*`, in the actor's database. From
`0.14.1` the Rust and TypeScript SDKs keep one row per pattern in the
table `wasmkeep_schema` (`pattern`, `version`): the version of the form
its tables are in, written when the pattern creates them. A pattern's
init reads it first, and fails, naming the pattern and both versions,
when it names a version later than the SDK reads: a later SDK release
wrote those tables, and this one would misread them. Deploy that release,
or a later one. No row is version 1, the form the `0.14.0` SDKs wrote: a
database written before `0.14.1` opens unchanged, and the init writes
nothing to it. Every form is version 1 so far. The forms each SDK writes
are listed in
[`conformance/schema/patterns.json`](../conformance/schema/patterns.json),
which both SDKs' tests check.

**How a pattern's tables may change.** Apps go back to an older SDK, and during a rollout an actor can run the new code, then
the old, then the new again. So a release that changes them follows one of two ways:

- **A column more, with a default, keeps the version.** An SDK that does not know it opens the table and gives new rows the
  default. Where its statement is an `INSERT OR REPLACE`, a row that it writes again gets the default too. So the new code
  must be right about rows that the old code wrote or changed since. The column goes into `added` in `patterns.json`, and the
  change needs a test that runs the statements of the release before on the new tables, as
  [those of the queue of 0.25.0](../conformance/schema/queue-0.25.0.json) are. The queue's `settled_attempt` (0.26) is the
  first. A new index that is not `UNIQUE`, or a new table that the old code can do without, is the same case. The table
  `wasmkeep_schema` itself gets no column: the SDKs for Go, Python and C fill it by position.
- **Anything else raises the version:** another type or meaning of a column, one that is gone or renamed, a new table that the old code
  would have to keep up. The init changes the tables and the row in `wasmkeep_schema` in one transaction, and writes the row over an older one.
  Older SDKs then refuse the actor's pattern, so **going back means restoring a backup**: the page on upgrading says so.

Outside this check are the indexes, which SQLite keeps right whoever writes, and two tables of a big room: `wasmkeep_pusher_idle`, where a
pusher begins after a cold start, and `wasmkeep_room_confirm`, a setting that each init writes again. A wrong or missing row there
costs a round of catching up, never a message ([why](adr/0066-what-two-sdk-releases-share.md#5-what-no-form-lists)).

**Classes and callers built with different releases.** The paths between them (`wasmkeep-queue/v1`, ...) keep their bytes, so any two releases since 0.15 work
together, in either order. What a release adds has a path of its own. A class that is older than its caller refuses it, and does nothing. A caller
from 0.27 says so, and names the class to build again; an older one can call it a failed call, which may have been done.

**A class's pattern data does not move between SDK languages.** A workflow's step results are
stored as the code encodes them (a `Stored` value in Rust, JSON in
TypeScript), which no column type tells apart. From 0.27 an instance has a mark that says whose they are, and a class in the other
language refuses it with a message that says so. Give the new class another name, and let the old one finish its instances. One that an SDK
before 0.27 started has no mark: keep its class in its language until it has ended. A sharded map, a directory, an aggregation tree and a big room are the exception: the Rust classes take over what
the TypeScript ones wrote ([map](kv-and-queues.md#from-the-typescript-classes-to-the-components),
[tree](designing-for-hot-actors.md#add-into-an-aggregation-tree),
[room](designing-for-hot-actors.md#from-typescripts-own-classes)). Not back: TypeScript's pusher refuses
what the Rust one has written. Of the other SDKs, those for Go, Python and C
keep one table, the replies of a [workflow's step handler](workflows.md), in
the same form and with the same bytes as in Rust.

**The scaling patterns' callers.** The aggregation tree
([ADR 0047](adr/0047-aggregation-trees-on-the-directory.md)) and the
sharded map ([ADR 0049](adr/0049-sharding-on-the-directory.md)) have node classes. Those of a map
(shard, keeper, directory) are Rust, and a release carries them [as
components](kv-and-queues.md#the-map-without-a-rust-toolchain): no language needs a class of its own.
A tree's (leaf, sum) are [a component
too](designing-for-hot-actors.md#add-into-an-aggregation-tree). TypeScript had its own until 0.21.
The Go and Python SDKs also have their callers: `directory` (a
map's lookup), `aggregate` (adds, reads, setup), the mapped `kv` client
(`kv.NewMap` in Go, `kv.MapClient` in Python) and `shard.Admin`
([Go](kv-and-queues.md#go), [Python](kv-and-queues.md#python)), and so do
the C and Zig SDKs (`wk_directory`, `wk_aggregate`, `wk_kv_map` and
`wk_shard_admin` in C; `wk.directory`, `wk.aggregate`, `wk.kv.MapClient`
and `wk.shard.Admin` in Zig: [C](kv-and-queues.md#c),
[Zig](kv-and-queues.md#zig)). An app in these languages deploys the
classes as internal ones and calls them; their `v1` wire is
the same from every SDK, the SDKs' tests read the shared vectors
([`conformance/patterns`](../conformance/patterns/README.md)), and a front
in Go, C and Zig passes the same split-under-writes and growing-tree tests
([`patterns_langs.rs`](../crates/wasmkeep-server/tests/patterns_langs.rs)).

## What the tiers require

The [language support policy](language-support.md) has the criteria, what
each tier promises, how a language moves between tiers and the history of
the moves. In short:

- **Experimental:** a counter passes the **same black-box test** as the Rust
  one (create, increment, persist across hibernation and restart) in nightly
  CI.
- **Supported:** a maintained toolchain and bindings; an SDK with the hooks,
  storage, alarms, calls, WebSockets, outbound HTTP (one request and
  several at once) and the key-value, queue and workflow clients; the
  counter, the chat room and the jobs app pass the shared tests
  (`--test languages`, `--test chat`, `--test jobs_langs`) in CI from a
  clean checkout with pinned tool versions; this page states its
  trade-offs with numbers from `bench/results`.
- **Recommended:** the one Supported language to pick when you have no
  preference: a native target, no embedded runtime, a guide, and the SDK
  that gets each feature first. Today Rust.

Languages that embed an interpreter or a garbage-collected runtime
(JavaScript, Python, Go, C#) produce larger components and wake more slowly than
Rust, C or Zig. The supported ones' numbers are published from `bench/run.sh` like the
others, so the trade-off is visible before you choose. They are measured
values, not limits: no tier requires a number.

A runtime embedded in a component is fixed when the component is built: a
security fix in CPython, QuickJS, StarlingMonkey, Go's or .NET's runtime
needs a rebuild and a redeploy of the component, not a server upgrade
([security and limits](language-support.md#9-security-limits-and-measurements)).

## Bring your own

If your language can produce a component that imports and exports what the
world declares, it works, whatever its tier: there is nothing
WasmKeep-specific in the binary format. Generate bindings from
[`crates/wasmkeep-wit/wit`](../crates/wasmkeep-wit/wit) with your toolchain's
`wit-bindgen` (or equivalent), and check the result with
`wasm-tools component wit your.wasm`.

If your toolchain only builds WASI 0.1 core modules, build a **reactor**
module (no `_start`) that already contains those bindings, and turn it
into a component with `wasmkeep build module.wasm -o actor.wasm`. It
applies the WASI 0.1 adapter the binary carries, then runs the checks a
deploy runs on the result
([what it does and does not do](language-support.md#4-tools-are-open-to-every-language)).
The Zig and D SDKs build with a script that applies the same adapter,
[`scripts/componentize-core.sh`](../scripts/componentize-core.sh) (C and C++ link with wasi-sdk's `wasm32-wasip2` target instead, which writes the component itself). The adapter serves your language's
own system calls only: it does not add the actor's hooks or imports, and
nothing stubs what is missing.
`wasmkeep deploy` checks every component, however it was built.
