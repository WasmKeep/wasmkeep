# WasmKeep actors in Blood

Write [WasmKeep](https://github.com/WasmKeep/wasmkeep/blob/main/README.md) actors in
[Blood](https://github.com/anomalyco/blood). The SDK is one file,
[`wasmkeep.blood`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/blood/wasmkeep.blood), over the
[C SDK](https://github.com/WasmKeep/wasmkeep/tree/main/sdks/c), and
[`build.sh`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/blood/build.sh) turns an app package into a
component.

Blood is **experimental** here
([languages](https://github.com/WasmKeep/wasmkeep/blob/main/docs/languages.md#blood)), and its authors call it
early pre-alpha: every release may break your code, and its ownership checker has
[known gaps](https://github.com/anomalyco/blood/blob/v0.0.22/.github/SECURITY.md). This SDK works with Blood **0.0.22**, and
`build.sh` refuses any other version. A bug in Blood can damage the data of the actor it runs in, not
another actor's nor the node's: each actor runs in its own WebAssembly sandbox.

## Start from nothing

On Linux x86_64, with a CPU that has AVX2, and Rust for `cargo install`:

```bash
git clone https://github.com/WasmKeep/wasmkeep && cd wasmkeep   # check out the tag of the release you run
cargo install wit-bindgen-cli --version 0.64.0 && cargo install wasm-tools
export BLOOD=$(scripts/install-blood.sh ~/.cache/wasmkeep)      # Blood 0.0.22, checked by SHA-256
export WASI_SDK=$(scripts/install-wasi-sdk.sh ~/.cache/wasmkeep)   # clang and wasi-libc, the same way

cp -r examples/blood-counter ../hits                            # your app: package.blood and .blood files
sdks/blood/build.sh ../hits hits.wasm
wasmkeep serve --actor hits=hits.wasm
curl -X POST localhost:8080/actor/hits/a                        # 1
```

Nothing goes on `PATH`. On another system, get Blood 0.0.22 from its
[releases](https://github.com/anomalyco/blood/releases) and set `BLOOD`; only Linux x86_64 is tested.

## An app

`package.blood`: the name is yours; the rest stays as it is. `build.sh` puts the SDK at `../wasmkeep`.

```blood
Package {
    name: "hits"
    deps: [Dep { name: "wasmkeep", source: .Path { path: "../wasmkeep" }, allow_ffi: true }]
    ffi: Ffi { symbols: ["actor_*"] }
}
```

`hits.blood`:

```blood
namespace hits

fn setup() needs { wasmkeep.Host } fails { wasmkeep.Error } {
    let _ = wasmkeep.exec("CREATE TABLE IF NOT EXISTS hits (at INTEGER NOT NULL)", [])?
}

fn handle(req: wasmkeep.Request) -> wasmkeep.Response needs { wasmkeep.Host } fails { wasmkeep.Error } {
    // Durable: the caller gets an answer only once the write is safe.
    let _ = wasmkeep.exec_durable("INSERT INTO hits (at) VALUES (?)", [.Int(wasmkeep.now_ms())])?
    let n = wasmkeep.query_int("SELECT count(*) FROM hits", [])?
    wasmkeep.reply(200, "$n hits on ${req.path()}\n")
}

// Once per deployed version, before any other event: create tables here.
@export("actor_init")
pub fn init() needs { wasmkeep.Host } { wasmkeep.finish(try setup()) }

// One request at a time, in arrival order: no locks needed.
@export("actor_fetch")
pub fn fetch() needs { wasmkeep.Host } { wasmkeep.answer(try handle(wasmkeep.request())) }
```

Write what the actor does in functions that may fail, and keep the exports to that one line: an export cannot
fail in Blood, and `try` turns the failure into a value that `finish` and `answer` handle.

## API

| | |
| --- | --- |
| `@export("actor_init")`, `@export("actor_alarm")` | End them with `finish(try f())`. A failure fails the event, which is tried again |
| `@export("actor_fetch")` | `answer(try handle(request()))`. A failure is logged and answers 500 `actor error`, without its text |
| `exec(sql, params)` | Rows changed; fails with `Error` (`kind`, `message`) |
| `exec_durable(sql, params)` | `exec`, returning only once the write is durable: replicated to the cluster's bucket, or fsynced on a single node. Use it for the writes your answer promises: after a plain `exec`, the last ones can be lost with the node. Inside a transaction it takes only `COMMIT` |
| `flush()` | Returns once everything committed so far is durable; fails with `Error` |
| `delete_self_durable()` | Deletes this actor now, returning once the delete is durable; fails with `Error` |
| `query(sql, params)` | `Rows`: `len()`, `columns()`, `is_null`, `int`, `real`, `text`, `blob`, each `(row, column)`. Valid until the event ends |
| `query_int(sql, params)` | First column of the first row; fails also without a row |
| `.Null`, `.Int(i)`, `.Real(f)`, `.Text(s)`, `.Blob(bytes)` | Parameters |
| `set_alarm(ms)`, `alarm()`, `clear_alarm()` | The actor's single alarm, ms since the Unix epoch |
| `self_address()` | `tenant`, `class_name`, `name` |
| `env(name)` | The class's configuration value or secret, if set |
| `Request` | `method()`, `path()` (with the query), `header(name)`, `body()` (fails on a broken body) |
| `reply(status, text)`, `Response { status, content_type, headers, body }` | Responses |
| `fetch(Fetch { url, method, headers, body, timeout_ms, limit })` | One outbound HTTP request; only `url` is required. `Fetched`: `status()`, `text()`, `body()`, `header(name)`. Any status is an answer; no answer, or a body cut short, is an `Error` |
| `log(line)`, `now_ms()` | The node's log; the clock |

**Not there yet:** WebSockets, calls to other actors, several outbound requests at once, and the
key-value, queue and workflow clients. The C SDK has them all: add a function to
[`flat.c`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/c/flat/flat.c) and its line to the `Host` service, as the others are.

## Traps

- **A null pointer to C is removed, not refused.** If you add an `extern service` of your own, a plain
  `Ptr<T>` parameter must not be null: `Ptr.null()` compiles without a warning, and a release build then
  traps before the call, so the optimizer drops the call and all that follows. Declare the parameter
  `Option<Ptr<T>>` and pass `.None`.
- **Blood replaces parts of libc.** Its runtime for WebAssembly defines functions such as `snprintf`,
  `strtod` and `getenv` for all the C linked with it, some as stubs: its `snprintf` writes an empty string.
  `build.sh` steers the SDK's C around that; C of your own must avoid them.
- **No pointers or `size_t` in a C struct** on wasm32: Blood refuses them. Pass scalars and slices, as
  `flat.c` does.

## Size and memory

The counter is 70 KB. A resident counter takes about what C's does: 162 to 244 KB with Blood and 148 to 198 KB
with C, over five and seven runs of 1,000 actors on one busy workstation (the growth of the server's resident
memory, wasmkeep 0.18.3). These are measured by hand, not by `bench/run.sh`: a scale, not a benchmark.

## Tests

The [counter](https://github.com/WasmKeep/wasmkeep/tree/main/examples/blood-counter) passes the same black-box test as every
language's, `fetch` gives the Rust SDK's answers, and a guest exercises the rest of the API
(`crates/wasmkeep-server/tests/guests/blood-sdk`). They run every night with the pinned compiler, not on every
change. To run them, with `BLOOD` and `WASI_SDK` set as above:

```bash
examples/blood-counter/build.sh && crates/wasmkeep-server/tests/guests/blood-sdk/build.sh
cargo nextest run -p wasmkeep-server --test languages --test fetch_langs --run-ignored only -E 'test(/^blood/)'
```
