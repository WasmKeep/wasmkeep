# WasmKeep actors in MoonBit

Write [WasmKeep](https://github.com/WasmKeep/wasmkeep/blob/main/README.md) actors in MoonBit. The SDK is one
package, [`wasmkeep`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/moonbit/wasmkeep/wasmkeep.mbt), over the bindings
`wit-bindgen moonbit` generates, and [`build.sh`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/moonbit/build.sh) turns an app
package into a component. MoonBit is **experimental**
([languages](https://github.com/WasmKeep/wasmkeep/blob/main/docs/languages.md#moonbit)): the language is pre-1.0,
and its tool versions must be pinned together. Linux only for now.

The SDK is a package with no third-party dependencies (only MoonBit's
core library and the generated bindings), plus
[`wire`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/moonbit/wire/wire.mbt), the pure framing and codecs its
key-value, queue and workflow clients use. It is not published on its
own: use it from the source of the WasmKeep release your server runs (a
clone at its tag, or the release's source archive), whose version it
has. It targets the `wasmkeep:actor@0.2.0` WIT world.

An app is a MoonBit package (its `.mbt` files and a `moon.pkg`) that
defines its hooks as `actor`:

```moonbit
///|
pub let actor : @wasmkeep.Actor = @wasmkeep.Actor::new(init=migrate, fetch~)

///|
fn migrate() -> Unit raise {
  @wasmkeep.exec("CREATE TABLE IF NOT EXISTS hits (at INTEGER NOT NULL)") |> ignore
}

///|
fn fetch(req : @wasmkeep.Request) -> @wasmkeep.Response raise {
  @wasmkeep.exec("INSERT INTO hits (at) VALUES (?)", params=[@wasmkeep.int(@wasmkeep.now_ms())]) |> ignore
  let n = @wasmkeep.query_int("SELECT count(*) FROM hits")
  @wasmkeep.reply(200, "\{n} hits on \{req.path}\n")
}
```

```text
import {
  "wasmkeep/actor/wasmkeep" @wasmkeep,
}
```

(`init` is MoonBit's package initializer, so the hook takes another name.)

Build it from the root of that source tree and serve it:

```bash
sdks/moonbit/build.sh path/to/app actor.wasm
wasmkeep serve --actor hits=actor.wasm
```

`build.sh` generates the bindings into `<app>/gen` (a MoonBit module named
`wasmkeep/actor`), copies the SDK in as packages `wasmkeep` and `wire` and
the app as package `app`, adds the glue that exports the app's hooks
([`glue/`](https://github.com/WasmKeep/wasmkeep/tree/main/sdks/moonbit/glue)), builds the core module with `moon build --target wasm`,
and makes the component with `wasm-tools component embed --encoding utf16`
(MoonBit strings are UTF-16) and `component new`. It needs `moon`,
`wit-bindgen` 0.64.0 and `wasm-tools`. `<app>/gen` is replaced on
every build; a `gen` directory the script did not write stops the build
instead. `WASMKEEP_WIT` names another WIT directory than the tree's
`crates/wasmkeep-wit/wit`.

CI pins MoonBit `0.10.20+65efd5b93` (the toolchain of `moon
0.1.20261104`), from `https://cli.moonbitlang.com/binaries/<version>/`
and `.../cores/core-<version>.tar.gz`, checked by SHA-256. A MoonBit
installation needs its core library bundled for the `wasm` target in
`$MOON_HOME/lib/core` (`moon bundle --target wasm --release` there); the
official installer does this, some distribution packages do not.

## API

What it lacks: [the experimental SDKs](https://github.com/WasmKeep/wasmkeep/blob/main/docs/languages.md#what-the-experimental-sdks-lack).

| | |
| --- | --- |
| Hooks | `Actor::new(init?, fetch?, alarm?, open?, message?, close?)`, each optional: `init : () -> Unit raise`, `fetch : (Request) -> Response raise`, `alarm : () -> Unit raise`, `open : (UInt64, String) -> Bool raise` (false refuses), `message : (UInt64, Message) -> Unit raise`, `close : (UInt64, Int, String) -> Unit raise`. Without `open`, connections are accepted when `message` is given. An error raised by `init` or `alarm` fails the event (an alarm is retried); one raised by `fetch` answers 500 |
| `exec(sql, params?)`, `exec_durable(sql, params?)` | Rows changed; a failed statement raises `Failure("<kind>: <message>")` |
| `query(sql, params?)` | `Rows`: `columns`, `values`, `count()`, `column(name)`, `get`, `get_int`, `get_real`, `get_text`, `get_blob`, `is_null` |
| `query_int(sql, params?)` | First column of the first row |
| `null()`, `int(n)`, `real(d)`, `text(s)`, `blob(b)` | Parameters (`Value`) |
| `set_alarm(ms)`, `get_alarm()`, `clear_alarm()` | The actor's single alarm, ms since the Unix epoch |
| `call(address, verb~, path~, headers~, body~)` | Calls another actor (`class/name`): a `CallResponse` (`status`, `headers`, `body`); no answer raises `Failure("<case>: <detail>")` |
| `send`, `send_binary`, `try_send(conn, message)` (`Ok`, or `Err` with `UnknownConnection` or `Backpressure`), `broadcast(text, except?)`, `close(conn, code~, reason~)`, `connections()` | WebSockets |
| `Request` | `method_`, `path` (with the query), `headers`; `header(name)`, `body()` and `text()` (raise `Failure` on a body read error) |
| `reply(status, text)`, `reply_bytes(status, type, bytes)`, `Response::with_header` | Responses |
| `env(name)` | The class's configuration value or secret, if set |
| `self_address()` | This actor's `Address` (`tenant`, `class`, `name`) |
| `fetch_url(url, verb~, headers~, body~, timeout_ms~, limit~)` | An outbound HTTP request (`http://` or `https://`; 10 s timeout and 16 MiB kept unless given): a `Fetched` (`status`, `headers`, `body`, `header(name)`); a failure raises `Failure` with its description. A body cut short is a failure (`<url>: incomplete body: ...`) |
| `KvClient::new(class, shards)`, `QueueClient::new(address)`, `WorkflowClient::new(class)` | The [key-value, queue](https://github.com/WasmKeep/wasmkeep/blob/main/docs/kv-and-queues.md#moonbit) and [workflow](https://github.com/WasmKeep/wasmkeep/blob/main/docs/workflows.md#moonbit) clients; they raise `ClientError` (`Conflict`, `KeyTooLong`, `Unknown`, `Finished`, `CallFailed`, `Refused`) |
| `flush()` | Returns once everything committed so far is durable |
| `delete_self_durable()` | Deletes this actor now, returning once the delete is durable |
| `delete_self()`, `now_ms()` | |

Body reads cache either the complete body or a failure; they never return
a failed stream's partial bytes. An uncaught `fetch` error is logged to
stderr and returns HTTP 500 with the public body `actor error\n`.

`fetch_url` sends one request and waits for it; there is no helper for
[several at once](https://github.com/WasmKeep/wasmkeep/blob/main/docs/languages.md#several-outbound-requests-at-once)
yet.

## Examples

- [`examples/moonbit-counter`](https://github.com/WasmKeep/wasmkeep/tree/main/examples/moonbit-counter): the counter.
- [`examples/moonbit-chat-room`](https://github.com/WasmKeep/wasmkeep/tree/main/examples/moonbit-chat-room): the chat room.
- [`examples/moonbit-jobs`](https://github.com/WasmKeep/wasmkeep/tree/main/examples/moonbit-jobs): the jobs app, over the key-value, queue and workflow clients.

They pass the same black-box tests as the Rust examples
(`crates/wasmkeep-server/tests/languages.rs`, `chat.rs`, `jobs_langs.rs`
and `workflows_langs.rs`), and a test guest's `fetch_url` gives the same
answers as the Rust SDK's `http::fetch` (`fetch_langs.rs`). `test/run.sh`
builds a test actor and runs its request handler under Node against fake
WASI HTTP imports (`sdks/test/fake-http.mjs`): body reads that end in
failed trailers, broken streams and complete bodies; then `moon test` runs
the `wire` package's tests, with the other SDKs' golden bytes. It needs
what `build.sh` needs, and Node.

## License

Apache-2.0; see `LICENSE` and `NOTICE`. WasmKeep is alpha.
