# Languages

Pick the language for your actors, and see what is particular to it. Classes in
different languages work together in one app, and call each other.

**No preference? Take Rust.** It is fast, small, and gets each feature first.

| Language | State | Get the SDK | Choose it for |
| --- | --- | --- | --- |
| [Rust](#rust) | **Supported**, recommended | `cargo add wasmkeep-sdk` | Speed, low memory, every feature |
| [TypeScript, JavaScript](#typescript) | **Supported** | `npm install @wasmkeep/sdk` | Web developers, typed clients, code shared with a page |
| [Python](#python) | **Supported** | `pip install wasmkeep` | Python code you have, a small number of actors |
| [Go (TinyGo)](#go) | **Supported** | `go get github.com/wasmkeep/wasmkeep/sdks/go@v0.33.0` | Go with small components |
| [Go (standard)](#standard-go) | **Supported**, by exception until 2027-03-10 | The same module | Go packages that TinyGo cannot build |
| [C, C++](#c-and-c) | **Supported** | `wasmkeep-c-sdk-0.33.0.tar.gz` from the [release](https://github.com/WasmKeep/wasmkeep/releases/tag/v0.33.0) | C libraries, low memory |
| [Zig](#zig) | **Supported** | `wasmkeep-zig-sdk-0.33.0.tar.gz` from the release | The smallest components |
| [D](#d), [MoonBit](#moonbit), [C#](#c-and-net), [Blood](#blood), [Goose](#goose) | Experimental | The repository, at the release's tag | Trying the language |

- **Supported**: a full SDK, tested before every release. A breaking change to
  the SDK comes with a deprecation first.
- **Experimental**: a counter works and is tested, but [something is
  missing](#what-the-experimental-sdks-lack). The SDK can change in any release.

[The policy](../about/language-support.md) has the exact rules, and what blocks
Kotlin, Java, Swift, Ruby, PHP and others. Any other language can work if it can
[build a component](#bring-your-own).

**Use the SDK version of your server.** Other pairs are not tested. The release
files are signed: [check a
download](../deploy/single-node.md#1-install-the-binary).

`wasmkeep new DIR --lang rust` starts a project, also with `typescript`,
`python` or `go`. For the others, copy an example. To build without installing
compilers, use [the toolchain image](../deploy/toolchain.md).

## Size, CPU and memory

The same counter in each language. An actor stays in memory between events, so
memory for each actor is often the number that matters.

| Language | Component | CPU for each request | Memory for each actor |
| --- | --- | --- | --- |
| Rust | 99 KB | 109 µs | 250 KB |
| C | 63 KB | 114 µs | 244 KB |
| Zig | 30 KB | 119 µs | 241 KB |
| Go (TinyGo) | 192 KB | 278 µs | 388 KB |
| TypeScript on QuickJS | 1.7 MB | 249 µs | 742 KB |
| TypeScript on StarlingMonkey | 13.4 MB | 394 µs | 3.46 MB |
| Python | 18.7 MB | 283 µs | 8.0 MB |
| Go (standard) | 2.75 MB | 526 µs, on another machine | 1.89 MB |

CPU and memory are
[measurements](../about/measurements.md#the-same-counter-in-every-language) of
2026-11-10 (WasmKeep 0.2.0 code, build `e3856a5`). C was measured with an older
build method. Standard Go was measured [in another
run](../about/measurements.md#standard-go-against-tinygo-and-rust), on a 4-vCPU
VM: there it used 1.5 times the CPU of Rust and 1.3 times that of TinyGo. Sizes
are those of the current examples.

Experimental languages, size only: MoonBit 49 KB, Blood 70 KB, Goose 75 KB, D 88
KB, C# 929 KB.

## Which language for a front

A [front](concepts.md#the-front) can be in Rust, TypeScript, Python, Go, C or
Zig, whatever the language of the actors. Each request starts a new instance of
the front, so you pay the start of the language **on every request**.

| The todo app's front | CPU, answered alone | CPU, signed in, with a call to an actor | Component |
| --- | --- | --- | --- |
| [Rust](../../examples/todo-front/front) | 0.02 ms | 0.02 ms | 0.1 MB |
| [C](../../examples/c-todo-front) | 0.02 ms | 0.03 ms | 0.1 MB |
| [Zig](../../examples/zig-todo-front) | 0.04 ms | 0.04 ms | 0.2 MB |
| [TypeScript](../../examples/ts-todo-front) on QuickJS | 0.3 ms | 0.4 ms | 1.8 MB |
| [Go](../../examples/go-todo-front) (standard) | 0.6 ms | 0.5 ms | 4.9 MB |
| TypeScript on StarlingMonkey | 0.7 ms | 1.1 ms | 13.3 MB |
| [Python](../../examples/py-todo-front) | 1.5 ms | 1.9 ms | 18.7 MB |

- **Rust, C or Zig** for a busy front.
- **TypeScript on QuickJS, or Go** for most: about two thousand requests a
  second for each core, by the CPU alone.
- **Python** for a small app in one language: a few hundred requests a second
  for each core.

A front is short, so it is easy to write again later in another language. The
actors and their data stay.

These are means of 3,000 requests in sequence, on 2026-12-26, with build
`0.20.1+0b0d24d24fd5` on a busy AMD Ryzen 9 7950X
([data](../../bench/results/2026-12-26-0b0d24d2-fronts.csv), [how to run
it](../../bench/README.md)). A second run was within a third. TinyGo was not
measured.

To write one, see the README for
[Rust](../../crates/wasmkeep-sdk/README.md#writing-a-front),
[TypeScript](../../sdks/typescript/README.md#writing-a-front),
[Python](../../sdks/python/README.md#writing-a-front),
[Go](../../sdks/go/README.md#writing-a-front),
[C](../../sdks/c/README.md#writing-a-front) or
[Zig](../../sdks/zig/README.md#writing-a-front). Any plain `wasi:http` component
is a front too.

## The same in every language

All the supported SDKs have storage, alarms, calls to one or several actors,
WebSockets, outbound HTTP, [files](files.md), fronts, [databases and
brokers](../connect/connections.md), and the clients for [key-value,
queues](kv-and-queues.md), [workflows](workflows.md) and [databases kept by one
actor](../connect/database.md). The [API reference](../reference/api.md) gives
each function's name in each language.

What differs is [one short list](../reference/api.md#what-an-sdk-does-not-have):

- [Typed clients](typed-clients.md): Rust and TypeScript.
- [Replay workflows](workflows.md): Rust and TypeScript.
- [Named steps](named-steps.md): Rust, Python, Go, C and Zig.
- The classes behind key-value, queues and the other patterns are in Rust. Each
  release has them already built, so you need no Rust to use them.

The shared tests check that these behave the same:

- A handler that fails answers `500` with `actor error`. The reason is only in
  the log.
- An actor without a WebSocket hook refuses the connection. With only a message
  hook, it accepts. In Rust, accept it in `on_websocket_open`.
- A header that came several times reads as its first value. Each SDK can also
  give all of them.
- A response header that the host refuses is left out and logged. The others are
  sent.
- A WebSocket message that was not queued has a reason: the connection is gone,
  or the client reads too slowly. Broadcasts skip both.
- In the pattern clients, `refused` means that the request was not carried out.
  `call` means that it may have been.
- After a `flush` or a durable delete that worked, the change survives the loss
  of the node.
- The [caller](concepts.md#calls-between-actors) of a request is the app's
  front, another actor or outside. A client cannot forge it.
- `query_int` fails when the query failed or gave no row. It never gives 0
  instead.
- For an outbound request, a timeout or limit of 0 means the default: 10 s and
  16 MiB. For a key's expiry, 0 means at once.

## Random numbers and the clock

**Draw random numbers and read the clock inside a handler, never at the top of a
module.** In TypeScript and Python, the build runs the top of your modules once
and saves the result. Every actor and every front request then starts with the
same "random" number, time or ID, until the next build.

| Language | For IDs, tokens and secrets | Repeats the same values |
| --- | --- | --- |
| Rust | `getrandom`, `rand::rng()`, `uuid` | - |
| TypeScript | `crypto.randomUUID()`, `crypto.getRandomValues()` | `Math.random()` at the top of a module, on QuickJS |
| Python | `secrets`, `uuid.uuid4()`, `os.urandom()` | A `random.Random()` made at the top of a module; `hash()` of a text |
| Go, both compilers | `crypto/rand` | - |
| C | `arc4random()`, `getentropy()` | `rand()` without `srand()` |
| Zig | C's `arc4random()` | A generator with a fixed seed |
| D | C's `arc4random()` | `rand()` |
| MoonBit | `wasi:random` (`@random.get_random_u64()`) | `Rand::chacha8()`, whose seed is fixed |

Never use `Math.random()` or Python's `random` for a secret. C#, Blood and Goose
were not tested for this.

## Several outbound requests at once

One outbound request blocks the handler until its answer. To send several
together, use the batch call. It takes about as long as its slowest request.

| Language | Call |
| --- | --- |
| Rust | `http::fetch_all` |
| TypeScript | `http.fetchAll` |
| Python | `http.fetch_all` |
| Go | `wasmkeep.FetchAll` |
| C | `wk_http_fetch_all` |
| Zig | `wk.fetchAll` |
| D, MoonBit, Blood, Goose | None: one request at a time |

Results come in the order of the requests, and one failure does not fail the
others. An actor has at most 16 requests open; the rest start as earlier ones
end. Goroutines on TinyGo do not help, and in StarlingMonkey the answers of the
engine's own `fetch` are lost when the handler returns.

To call several actors at once, use `calls::call_many` (Rust), `actors.callMany`
(TypeScript), `actors.call_many` (Python), `wasmkeep.CallMany` (Go),
`wk_call_many` (C) or `wk.callMany` (Zig).

## Rust

Build with `cargo build --release --target wasm32-wasip2`. Start with the
[Quickstart](../start/quickstart.md), then the [SDK's
README](../../crates/wasmkeep-sdk/README.md). Rust is also the only language
with [WASI 0.3](wasi-0-3.md), which is experimental.

## TypeScript

Build with `npx wasmkeep-ts build src/index.ts -o actor.wasm`. More in the
[SDK's README](../../sdks/typescript/README.md).

### QuickJS or StarlingMonkey

Your code runs on a JavaScript engine inside the component. **QuickJS** is the
default: a smaller component, less memory and less CPU for each request. Take
**StarlingMonkey** (`wasmkeep-ts build --engine starlingmonkey`) when your code
or an npm package needs its Web APIs, or computes for milliseconds in each
event. The same plain JavaScript took 3.8 ms there, and 5.8 ms on QuickJS
([measured](../about/measurements.md#typescript-on-quickjs-against-starlingmonkey)).

On QuickJS:

- **Not there:** `URL`, `URLSearchParams`, `fetch`, `Headers`, `Request`,
  `Response`, streams, `Blob`, `AbortController`, `setTimeout` and
  `structuredClone`. Code that uses one fails at build time or when called, and
  the error names `--engine starlingmonkey`.
- **There:** `atob`, `btoa`, `queueMicrotask`, `performance` and `WeakRef`.
- **From the SDK:** `console`, `crypto.getRandomValues`, `crypto.randomUUID`,
  and `TextEncoder` and `TextDecoder` for UTF-8 without streaming. There is no
  `crypto.subtle`.
- If you import `wasmkeep:*` or `wasi:*` interfaces directly, an absent value is
  `null`, not `undefined`.

Neither engine has `Intl` or a JIT. For outbound HTTP, use the SDK's
`http.fetch` on both: handlers are synchronous.

## Python

Build with `python -m wasmkeep build app -o actor.wasm`. More in the [SDK's
README](../../sdks/python/README.md). CPython is inside the component, so Python
has the largest components and by far the most memory for each actor.

## Go

Build with TinyGo 0.45 or newer, `tinygo build -target=wasip2`, and the WIT
files in the module: [the full command](../../sdks/go/README.md#install). The
[clients](kv-and-queues.md#go) take `wasmkeep.Caller`.

- TinyGo does not compile all of the standard library. Its documentation lists
  what builds. The SDK itself avoids `fmt` and reflection.
- The garbage collector runs inside the request. The counter's slowest 1% took
  10 times its median for reads and 40 times for writes. Rust stays under 1.5
  times. Allocate less in each event to shorten this.
- Reading a large result briefly takes twice its size in memory.

### Standard Go

The same source builds with Go 1.27.1 or later and
[componentize-go](https://github.com/bytecodealliance/componentize-go) 0.5.4:
run `componentize-go build -o actor.wasm` in the app's directory
([README](../../sdks/go/README.md#standard-go)). What builds with `go build` for
`wasip1` builds here.

- Each actor carries Go's runtime: 5 times the memory of TinyGo, but a shorter
  tail (1.0 ms against 1.9 ms for the slowest 1% of reads).
- Inside a git checkout, set `GOFLAGS=-buildvcs=false`.
- On Linux x86_64, install the tools with `scripts/install-standard-go.sh DIR`.
  It checks their SHA-256 and prints where they are: it does not change `PATH`.
  With `go install`, componentize-go downloads its own binary on first use,
  unchecked.

It is Supported [by exception](../about/language-support.md#exceptions): its
tests must stay green for 90 days, until 2027-03-10.

## C and C++

The build command is in the archive's README and in [the SDK's
README](../../sdks/c/README.md). You need clang and wasi-libc from wasi-sdk, for
`wasm32-wasip2`. The SDK wraps the C bindings that `wit-bindgen c` makes.

## Zig

The build command is in the archive's README and in [the SDK's
README](../../sdks/zig/README.md). The SDK wraps the C one. Link with
`--stack 1048576`: Zig's default stack of 16 MiB costs megabytes for each actor.

## What the experimental SDKs lack

Look here before you begin with one of them.

| | D | MoonBit | Blood | Goose |
| --- | --- | --- | --- | --- |
| WebSockets | Yes | Yes | No | No |
| Calls to other actors | One at a time | One at a time | No | No |
| Deleting the actor | Yes | Yes | Durable delete only | Durable delete only |
| Requests out | One at a time | One at a time | One at a time | One at a time |
| Key-value, queue and workflow clients | Yes | Yes | No | No |
| Files, connections, sharded maps, counting trees, big rooms, the database client, typed clients, fronts | No | No | No | No |

C# has no SDK at all. You can still call what an SDK lacks through the bindings
made from the [WIT files](../../crates/wasmkeep-wit/wit/actor.wit). There is no
date for the missing parts.

### D

[SDK](../../sdks/d), [counter](../../examples/d-counter), [chat
room](../../examples/d-chat-room), [jobs app](../../examples/d-jobs). LDC builds
it with `-betterC`: no garbage collector, no exceptions, and none of the
standard library that needs the D runtime. What the SDK returns lives until the
event ends.

### MoonBit

[SDK](../../sdks/moonbit), [counter](../../examples/moonbit-counter), [chat
room](../../examples/moonbit-chat-room), [jobs
app](../../examples/moonbit-jobs). The language is before 1.0 and broke its
string layout in 2026, so use the compiler version that CI pins (0.10.20).

### C# and .NET

There is only a [counter](../../examples/csharp-counter), on the generated
bindings. All the tools are previews, and the first restore downloads about 800
MB. The project is set up for Linux x64; there is no compiler for macOS. Build
with its `build.sh`, which uses a wasi-sdk checked by SHA-256. A bare
`dotnet build` downloads one without a check.

### Blood

Start from the [README](../../sdks/blood/README.md) and the
[counter](../../examples/blood-counter). It works with Blood 0.0.22 only.

**Do not keep data you need in it.** Blood is early pre-alpha, and its authors
say that its ownership checker accepts some unsafe programs. Such a bug can
damage the data of the actor it runs in, but not another actor's nor the node's.

### Goose

Start from the [README](../../sdks/goose/README.md) and the
[counter](../../examples/goose-counter). It works with Goose v2026.6 only.

Growing data lives on stacks of a fixed size: 4 MB each, or `GOOSE_STACK`.
Choose one above your largest array, and limit what a request can make the actor
hold. Past it, the event ends with a 500. The SDK's build adds this check. If
the check missed a case, that actor's own data could be damaged, not another
actor's nor the node's.

## Bring your own

Any language works if its tools can make a WASI 0.2 component that implements
the [`wasmkeep:actor` world](../../crates/wasmkeep-wit/wit/actor.wit).
WebAssembly for the browser is something else: wasm-bindgen, Emscripten, Blazor
or Pyodide output does not run here.

1. Generate bindings from [the WIT files](../../crates/wasmkeep-wit/wit) with
   `wit-bindgen` or your own tool.
2. If your compiler makes a component, deploy it as it is.
3. If it makes only a WASI 0.1 module, build a **reactor** (no `_start`) with
   those bindings in it. Then run `wasmkeep build module.wasm -o actor.wasm`.
   [What it does and
   refuses](../about/language-support.md#build-tools-for-every-language).

`wasm-tools component wit your.wasm` shows what a component imports and exports.
`wasmkeep deploy` checks every component.

## Upgrading an SDK

- **Upgrade every node first, then deploy.** A component may import a function
  that an older node does not have. `wasmkeep deploy` refuses it then, and names
  the node. [What the check cannot
  see](../operate/upgrading.md#upgrade-the-nodes-then-deploy-new-functions).
- **Rebuild to get a security fix of an embedded runtime.** QuickJS,
  StarlingMonkey, CPython and the Go and .NET runtimes are inside your
  component. Upgrading the server does not patch them.
- **Keep a stateful class in its language.** A workflow class in Rust and one in
  TypeScript store their results differently, and the class refuses the other's.
  Instances without a mark of their language are not checked. To change
  language, give the new class another name and let the old one finish.
- If a class answers a client that it does not know an operation, rebuild the
  class with the client's SDK version or a later one.

### The SDKs' own tables

Key-value, queues, workflows, rooms and the other patterns keep their data in
tables named `wasmkeep_*`, in the actor's database. Do not change them. The
table `wasmkeep_schema` holds the version of each pattern's tables.

**If a later SDK changed that version, an older SDK refuses the pattern.** To
roll back past it, restore a backup. Every version is 1 today, so you can roll
back.

For contributors, the rule for a change:

- A new column with a default, a new index that is not `UNIQUE`, or a new table
  that the old code can do without keeps the version. The new code must accept
  rows that the old code wrote since. Add it to
  [`patterns.json`](../../conformance/schema/patterns.json), with a test that
  runs the older statements on the new tables. `wasmkeep_schema` itself gets no
  column.
- Anything else raises the version. The init changes the tables and the row of
  `wasmkeep_schema` in one transaction.

[ADR 0066](../adr/0066-what-two-sdk-releases-share.md) has the reasons, and what
two releases share.
