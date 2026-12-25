# WasmKeep actors in Goose

Write [WasmKeep](https://github.com/WasmKeep/wasmkeep/blob/main/README.md) actors in
[Goose](https://github.com/aardappel/goose). The SDK is one module,
[`wasmkeep.goose`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/goose/wasmkeep.goose), over the
[C SDK](https://github.com/WasmKeep/wasmkeep/tree/main/sdks/c), and
[`build.sh`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/goose/build.sh) turns a program into a component.

Goose is **experimental** here
([languages](https://github.com/WasmKeep/wasmkeep/blob/main/docs/languages.md#goose)), and a young language: this SDK
works with Goose **v2026.6**, and `build.sh` refuses any other version. Each growing array has a fixed reservation,
4 MB by default: one that outgrows it ends the event with a 500, and the actor goes on with its next event
([below](#the-size-of-a-stack)).

## Start from nothing

On Linux x86_64, with Rust for `cargo install`:

```bash
git clone https://github.com/WasmKeep/wasmkeep && cd wasmkeep   # check out the tag of the release you run
cargo install wit-bindgen-cli --version 0.64.0
export GOOSE=$(scripts/install-goose.sh ~/.cache/wasmkeep)         # Goose v2026.6, checked by SHA-256
export WASI_SDK=$(scripts/install-wasi-sdk.sh ~/.cache/wasmkeep)   # clang and wasi-libc, the same way

cp -r examples/goose-counter ../hits                            # your app: a .goose file
sdks/goose/build.sh ../hits/counter.goose hits.wasm
wasmkeep serve --actor hits=hits.wasm
curl -X POST localhost:8080/actor/hits/a                        # 1
```

Nothing goes on `PATH`. On another system, get Goose v2026.6 from its
[releases](https://github.com/aardappel/goose/releases) and set `GOOSE`; only Linux x86_64 is tested.

## An app

```goose
import wasmkeep;

// Once per deployed version, before any other event: create tables here.
export fn actor_init() {
    wasmkeep::exec("CREATE TABLE IF NOT EXISTS hits (at INTEGER NOT NULL)");
}

// One request at a time, in arrival order: no locks needed.
export fn actor_fetch() {
    // Durable: the caller gets an answer only once the write is safe.
    wasmkeep::exec_durable("INSERT INTO hits (at) VALUES (?)", wasmkeep::now_ms());
    let n = wasmkeep::query_int("SELECT count(*) FROM hits");
    wasmkeep::reply(200, str(n, " hits on ", wasmkeep::path(), "\n"));
}
```

`export fn actor_alarm()` answers the alarm. Leave out the hooks you do not need. A `main`, if you write one, runs once
per instance, before its first hook, and globals last as long as the instance does: until the actor hibernates, or an
event ends in an error. What must last goes in the database.

## API

| | |
| --- | --- |
| `exec(sql, a, b, ...)` | Rows changed. Up to 4 parameters: integers, floats, text (`u8` slices), `blob(bytes)`, `null_value()`; call `bind(v)` first for each one before those |
| `exec_durable(sql, a, b, ...)` | `exec`, returning only once the write is durable: replicated to the cluster's bucket, or fsynced on a single node. Use it for the writes your answer promises: after a plain `exec`, the last ones can be lost with the node. Inside a transaction it takes only `COMMIT` |
| `flush()`, `try_flush()` | Returns once everything committed so far is durable; `try_flush` gives 0, or -1 |
| `delete_self_durable()`, `try_delete_self_durable()` | Deletes this actor now, returning once the delete is durable; `try_` gives 0, or -1 |
| `query(sql, a, b, ...)` | `Rows`: `rows()`, `columns()`, then `int`, `real`, `bytes` (text and blobs), `is_null`, each `(row, column)`. Valid until the event ends |
| `query_int(sql, a, b)` | First column of the first row; a query that failed or gave no row ends the event |
| `try_exec(sql)`, `try_exec_durable(sql)`, `try_query(sql)` | The same after `bind`, for a failure you handle: -1, or `!rows.ok()`; then `error_kind()` and `error()` |
| `fail(message)` | Fails an `actor_init` or `actor_alarm` that ends normally: it is tried again |
| `set_alarm(ms)`, `alarm()`, `clear_alarm()` | The actor's single alarm, ms since the Unix epoch; -1 without one |
| `self_tenant()`, `self_class()`, `self_name()` | The actor's address |
| `env(name, out)` | Appends the class's configuration value or secret to `out`; false if it is not set |
| `method()`, `path()`, `header(name, out)`, `body()`, `try_body(out)` | The request; `path` has the query |
| `reply(status, body)`, `reply(status, content_type, body)`, `reply_header(name, value)` | The answer; without one, a 500 |
| `try_fetch(url, method, body, timeout_ms, limit)` | One outbound HTTP request; only `url` is required, and `fetch_header(name, value)` comes before it. `ok()`, `status()`, `bytes()`, `header(name, out)`. Any status is an answer; no answer, or a body cut short, is not `ok()`, and `error()` says why |
| `now_ms()`, `print(...)` | The clock; a line in the node's log |

**A failure ends the event.** `exec`, `exec_durable`, `query` and `body` do not return when they fail: the reason goes to the node's log
and the caller gets a 500, as with Goose's own `abort` and its failed checks. The statements that ran before it stay.
Use the `try_` form for a failure you expect.

**Not there yet:** WebSockets, calls to other actors, several outbound requests at once, and the
key-value, queue and workflow clients. The C SDK has them all: add a function to
[`flat.c`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/c/flat/flat.c), and its line to `adapter.h` and
`wasmkeep.goose`, as the others are.

## The size of a stack

A Goose program keeps its growing data on a few stacks, each a fixed reservation. An actor's are 4 MB each:

```bash
GOOSE_STACK=16M sdks/goose/build.sh ../hits/counter.goose hits.wasm
"$GOOSE" check --stacks --stdlib ../hits/gen/stdlib ../hits/counter.goose   # how many there are, after a build
```

They all count toward the actor's memory limit (128 MB by default), whether used or not, but what a stack does not use
takes no memory on the node.

Goose expects a protected page behind each stack, which WebAssembly does not have, so `build.sh` has clang check every
write of the program, and rewrites the steps that move a stack's end so that they are checked too
([`guard.h`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/goose/guard.h)). The write that would leave the
stack does not happen: the event ends there. The check costs about half a nanosecond per write: nothing we could
measure on the counter, about twice the CPU in loops that only write.

The check is made for the C that this version of Goose writes, and `build.sh` stops on a form it does not know. Should it
miss a case, that actor's own data could be damaged, not another actor's, another app's or the node's. To stay clear of
it, choose a `GOOSE_STACK` above your largest array, and limit what a request can make the actor hold.

## Traps

- **`actor_init` is not a start-up hook.** It runs once per actor and version, not at each wake. Set up globals in
  `main`, tables in `actor_init`.
- **No threads, no files.** A program that uses `thread_spawn` or `os` files builds, and fails when it gets there. C of
  the program's own (a `.build` file) is not linked.
- **Text is bytes.** SQLite takes a `u8` slice as text; wrap binary data in `blob(...)`.

## Size and memory

The counter is 75 KB. A resident counter takes a little more than C's: 183 to 201 KB with Goose and 148 to 181 KB with C,
over six runs of each with 1,000 actors on one busy workstation (the growth of the server's resident memory, wasmkeep 0.18.3).
These are measured by hand, not by `bench/run.sh`: a scale, not a benchmark.

## Tests

The [counter](https://github.com/WasmKeep/wasmkeep/tree/main/examples/goose-counter) passes the same black-box test as every
language's, `try_fetch` gives the Rust SDK's answers, and a guest exercises the rest of the API and every way we know to
outgrow a stack (`crates/wasmkeep-server/tests/guests/goose-sdk`). They run every night with the pinned compiler, not
on every change. To run them, with `GOOSE` and `WASI_SDK` set as above:

```bash
examples/goose-counter/build.sh && crates/wasmkeep-server/tests/guests/goose-sdk/build.sh
cargo nextest run -p wasmkeep-server --test languages --test fetch_langs --run-ignored only -E 'test(/^goose/)'
```
