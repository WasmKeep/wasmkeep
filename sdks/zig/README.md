# WasmKeep actors in Zig

Write [WasmKeep](https://github.com/WasmKeep/wasmkeep/blob/main/README.md)
actors as a Zig file with a few public functions. The SDK,
[`wasmkeep.zig`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/zig/wasmkeep.zig),
wraps the [C SDK](https://github.com/WasmKeep/wasmkeep/tree/main/sdks/c)
(translated with `zig translate-c`). Needs Zig 0.17. It carries the
server's version (`wk.version`) and targets the `wasmkeep:actor@0.2.0`
WIT world.

```zig
const std = @import("std");
const wk = @import("wasmkeep");

// Once per deployed version, before any other event: create tables here.
pub fn init() !void {
    _ = try wk.exec("CREATE TABLE IF NOT EXISTS hits (at INTEGER NOT NULL)", .{});
}

// One HTTP request at a time, in arrival order: no locks needed.
pub fn fetch(req: *wk.Request) !wk.Response {
    _ = try wk.exec("INSERT INTO hits (at) VALUES (?)", .{wk.nowMs()});
    const n = try wk.queryInt("SELECT count(*) FROM hits", .{});
    return wk.reply(200, "{d} hits on {s}\n", .{ n, req.path });
}

pub fn wsMessage(conn: u64, data: []const u8, binary: bool) void {
    _ = conn;
    if (!binary) wk.broadcast(data);
}

comptime {
    wk.actor(@This()); // exports the hooks this file declares
}
```

A release carries this SDK as
`wasmkeep-zig-sdk-<version>.tar.gz`, named in its signed `SHA256SUMS`: the Zig
files, the C SDK with its bindings already generated, the WIT and the
componentize script, so building needs no clone and no wit-bindgen. Its
README has the build command for the extracted directory.

From a clone, build it with
[`examples/zig-counter/build.sh`](https://github.com/WasmKeep/wasmkeep/blob/main/examples/zig-counter/build.sh)
as a template (it sets up the `wasmkeep` and `wasmkeep_c` modules), then
`wasmkeep serve --actor hits=actor.wasm`. Keep its `--stack 1048576`: Zig's
default stack is 16 MiB, and it is reserved in every actor's memory, so
each resident actor would take several times the memory (2.7 MB instead
of 0.57 MB, measured with huge pages on).

## API

| | |
| --- | --- |
| Hooks | `init`, `fetch`, `alarm`, `wsOpen` (return false to refuse), `wsMessage`, `wsClose`; all optional. Without `wsOpen`, connections are accepted when `wsMessage` is declared. A returned error fails `init`/`alarm` (an alarm is retried) and makes `fetch` answer 500 `actor error`; the error is logged |
| `wk.exec(sql, .{params})`, `wk.execDurable` | Rows changed; `error.Sql` (then `wk.lastError()`, `wk.lastErrorKind()`) |
| `wk.query(sql, .{params})` | `Rows`: `len()`, `int`, `real`, `text(row, col)`, `column("name")`, `deinit()` |
| `wk.queryInt(sql, .{params})` | First column of the first row; `error.Sql` also without a row |
| Parameters | integers, floats, bools, `null`, optionals, strings (`[]const u8`, bound as text), `wk.Blob{ .bytes = b }` |
| `wk.setAlarm(ms)`, `wk.getAlarm()`, `wk.clearAlarm()` | The actor's single alarm, ms since the Unix epoch |
| `wk.call(address, method, path, body)` | `CallResponse`: `status()`, `body()`, `deinit()`; `error.Call` |
| `wk.callMany(calls, out)` | Several calls at once, at most 16 (`wk.CallEntry`); each `CallResult`: `ok()`, `status()`, `body()`, `errorKind()`, `deinit()` |
| `wk.fetch(url, options)`, `wk.fetchAll(requests, out)` | Outbound HTTP, one request or several at once ([below](#outbound-http)); `Fetched`: `status()`, `body()`, `header(name)`, `err()`, `deinit()`; `error.Fetch` |
| `wk.send`, `wk.sendBinary`, `wk.broadcast`, `wk.close`, `wk.connectionCount`, `wk.connections` | WebSockets; a send that returns false has its reason in `wk.lastErrorKind()`: `unknown-connection` (gone) or `backpressure` (the client reads too slowly) |
| `req.method`, `req.path`, `req.readBody()`, `req.header("name")` | The request; `readBody` returns `error.Body` on failure (`lastError()` has the detail). `req.readBodyUpTo(limit)` reads no further than a byte past the limit (`error.TooLarge`). The body and each header's value live until the handler returns: copy what you keep longer |
| `req.caller()` | Who sent the request: `.front` (the app's front), `.{ .actor = address }` (another actor) or `.outside` (a client). A client cannot forge it: `if (req.caller() != .front) return wk.reply(403, "forbidden\n", .{});` |
| `req.host()`, `req.scheme()`, `wk.unavailable()` | The request's authority, or `null`; `"https"` or `"http"`; and the answer to the call that failed just now: 503 with `Retry-After: 1` when trying again may work, else 500. A client chooses the first two: never decide by them what a request may do |
| `wk.reply(status, fmt, args)`, `wk.replyBytes(status, content_type, body)` | Responses |
| `wk.env(name)` | The class's configuration value or secret (`deploy --config`, `secrets set`, `serve --env`; last wins; see [`env`](https://github.com/WasmKeep/wasmkeep/blob/main/docs/reference/api.md#interface-env)), or `null` |
| `wk.selfAddress()` | This actor's `Address` (`tenant`, `class`, `name`) |
| `wk.setHeader(&response, name, value)` | Adds a header to a response |
| `wk.blobs`: `put`, `get`, `head`, `delete`, `list`, `listAll`, `openRead`, `openWrite`, `linkDownload`, `linkUpload` | [Files](../../docs/files.md); `error.Conflict`, `error.Unavailable`, ... |
| `wk.db.Client`: `query`, `exec`, `batch`, `read`, `migrations`, `migrate` | The client of a [database kept by one actor](../../docs/database.md): SQL that another actor runs; `error.Sql`, `error.Call`, ... and `wk.db.lastError()`. Add the C SDK's `wasmkeep_db.c` to the build |
| `wk.pg`: `query`, `exec`, `batch`, `begin` (a `Transaction`) | [PostgreSQL](../../docs/connect-postgres.md) through a connection of the app; `error.Sql`, `error.Timeout`, ... and `wk.pg.lastFailure()`, with the SQLSTATE and if a retry is safe. Add the C SDK's `wasmkeep_connect.c` to the build |
| `wk.mysql`: `query`, `exec`, `batch` | [MySQL and MariaDB](../../docs/connect-mysql.md), the same way; `wk.mysql.lastFailure()` has the error number |
| `wk.redis`: `command`, `pipeline`, `atomic` | [Redis and Valkey](../../docs/connect-redis.md), the same way: a `Reply`, whose `value()` has `text`, `int`, `at`, ... |
| `wk.nats`: `publish`, `publishToStream`, `request` | [NATS](../../docs/connect-nats.md), the same way; `wk.nats.lastFailure()` |
| `wk.flush()` | Returns once everything committed so far is durable; `error.Sql` |
| `wk.deleteSelf()`, `wk.deleteSelfDurable()` | Deletes this actor when the event ends, or now, returning once the delete is durable (`error.Sql`) |
| `wk.nowMs()` | |

Body reads cache either the complete body or a failure; they never return
a failed stream's partial bytes, nor a body whose completion the host
reported as failed. The compatibility helper `req.body()`
panics on failure; use `try req.readBody()` to propagate it or `catch` to
handle it explicitly.

## Writing a front

A front is an app's stateless component ([ADR 0023](../../docs/adr/0023-the-front.md)):
it gets every request outside `/actor/` and `/_wasmkeep/`, routes, signs users in, and
calls the app's actors as an inside caller, so their classes can be `internal`. It is
`wk.front` in the place of `wk.actor`:

```zig
pub fn fetch(req: *wk.Request) !wk.Response {
    if (!signedIn(req)) return wk.reply(401, "sign in\n", .{}); // your own check
    if (req.isWebSocket()) return wk.handOff("room", "lobby", "/ws");
    var r = wk.call("todos/alice", "GET", "/", "") catch return wk.unavailable();
    defer r.deinit();
    return wk.reply(200, "{s}", .{r.body()});
}

comptime {
    wk.front(@This());
}
```

It is built for the front's world: C bindings for the world `front`, `-DWK_FRONT`, and
the C SDK's `wasmkeep_front.c`
([`examples/zig-todo-front/build.sh`](../../examples/zig-todo-front/build.sh)).

| Function | |
| --- | --- |
| `req.isWebSocket()`, `wk.handOff(class, name, path)` | A client's WebSocket upgrade, and the answer that opens it on an actor. Check the client and the name first: an `internal` class trusts the path |
| `req.isChannelHandshake()`, `wk.acceptChannels(req, paths, keep)` | A channel socket, which carries several actors, and the answer that accepts it |
| `req.isChannel()` | One channel of it, to `wk.handOff` or refuse. `isWebSocket` is false for it |
| `wk.room.serve(req, rooms)` | Answers a page's three requests to a room (`@wasmkeep/sdk/browser`): you say who may do what ([guide](https://github.com/WasmKeep/wasmkeep/blob/main/docs/designing-for-hot-actors.md#the-fronts-half)) |
| `wk.room.Client.join(directory, client, after)` | The answer that hands a client to the edge of a big room that has it |

A front has every client of the SDK. Each request gets a new instance, so it has no
storage, alarms or WebSockets of its own: one that uses them does not compile, and the
compiler says why. An error that `fetch` returns is a 500 which says nothing of it, and
is in the log.

## Outbound HTTP

`wk.fetch` sends one request and waits for its response; `wk.fetchAll`
sends several
[at once](https://github.com/WasmKeep/wasmkeep/blob/main/docs/languages.md#several-outbound-requests-at-once)
and waits for all of them. They wrap the C SDK's `wk_http_fetch` and
`wk_http_fetch_all`, and pass the same shared tests.

```zig
var r = wk.fetch("https://api.example.com/price", .{ .timeout_ms = 2000 }) catch
    return wk.reply(502, "{s}\n", .{wk.lastError()});
defer r.deinit();
return wk.reply(200, "{d}: {s}\n", .{ r.status(), r.body() });
```

`FetchOptions`, all optional: `method` (GET), `headers` (`[]const
wk.c.wk_header`), `body` (sent with its `content-length`), `timeout_ms`
(connecting, the first byte and each gap between bytes; 10 s), `limit`
(body bytes kept, the rest dropped unread and not an error; 16 MiB). A
status, 404 or 500 included, is never an error; `error.Fetch` is returned
when the request fails or its body breaks before its end, and
`wk.lastError()` says why (`incomplete body` for the latter).

`wk.fetchAll(requests, out)` takes `[]const wk.FetchRequest` (`url`,
`options`) and fills `out` (as long): `ok()`, `status()`, `body()`,
`header(name)`, or `err()` for a request with no response; `deinit()`
each. The requests are open together; past the host's 16 per actor, the
rest start as earlier ones finish.

## Key-value and queues

`wk.kv` and `wk.queue` ([`kv.zig`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/zig/kv.zig), [`queue.zig`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/zig/queue.zig))
wrap the C SDK's clients of
[ADR 0015](https://github.com/WasmKeep/wasmkeep/blob/main/docs/adr/0015-kv-and-queues-as-sdk-patterns.md) for the
Rust shard and queue classes ([`examples/jobs`](https://github.com/WasmKeep/wasmkeep/tree/main/examples/jobs)), with
Zig errors (`wk.kv.Error`, `wk.queue.Error`; details in `lastError()`) and
slices:

```zig
const store = wk.kv.Client.init("kv", 8).withReadCache(60_000);
const jobs = wk.queue.Client.init("queue/jobs");

const version = try store.put("user:42", "Ada");
_ = try store.compareAndSet("user:42", version, "Ada L."); // error.Conflict if it moved
_ = try jobs.send("resize 42");
// In fetch: if (wk.queue.isDelivery(req)) return wk.queue.handleDelivery(req, work);
```

The guide is [Key-value and queues](https://github.com/WasmKeep/wasmkeep/blob/main/docs/kv-and-queues.md#zig); the
jobs app is [`examples/zig-jobs`](https://github.com/WasmKeep/wasmkeep/tree/main/examples/zig-jobs).

## Scaling patterns

`wk.directory`, `wk.aggregate`, `wk.shard` and `wk.kv.MapClient`
([`directory.zig`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/zig/directory.zig),
[`aggregate.zig`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/zig/aggregate.zig),
[`shard.zig`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/zig/shard.zig))
wrap the C SDK's callers of the aggregation tree
([ADR 0047](https://github.com/WasmKeep/wasmkeep/blob/main/docs/adr/0047-aggregation-trees-on-the-directory.md))
and the sharded map
([ADR 0049](https://github.com/WasmKeep/wasmkeep/blob/main/docs/adr/0049-sharding-on-the-directory.md)),
whose classes are a release's components or Rust (maps), Rust or TypeScript (trees):

```zig
const admin = wk.shard.Admin.init("kv", "users");
const views = wk.aggregate.Client.init("views").routeLeaves(8);

_ = try admin.setup(8); // error.NotBuilt: run it again
var users = wk.kv.MapClient.init("kv", "users");
defer users.deinit();
users.routeShape(8);
_ = try users.put("user:42", "Ada"); // error.Closed if its range kept moving
try views.add("10.0.0.7", &.{.{ .series = "total", .amount = 1 }});
```

The guide is [Key-value and queues](https://github.com/WasmKeep/wasmkeep/blob/main/docs/kv-and-queues.md#zig).

`wk.room.Client` publishes into a [big room](https://github.com/WasmKeep/wasmkeep/blob/main/docs/designing-for-hot-actors.md#use-the-reconnecting-room-for-one-ordered-stream)
and reads its history: `publish`, `history`, `historyJson`.

## Workflows

For [named steps](https://github.com/WasmKeep/wasmkeep/blob/main/docs/named-steps.md),
link `wasmkeep_steps.c`. Use `wk.workflow.initHandler` and `wk.workflow.handle`.
Set `pub const panic = wk.workflow.panic;` in the root file.

`wk.workflow` ([`workflow.zig`](https://github.com/WasmKeep/wasmkeep/blob/main/sdks/zig/workflow.zig)) wraps the C SDK's client
of [ADR 0019](https://github.com/WasmKeep/wasmkeep/blob/main/docs/adr/0019-workflows-as-an-sdk-pattern.md)'s
workflows, for a workflow class run by the Rust SDK
([`examples/workflows`](https://github.com/WasmKeep/wasmkeep/tree/main/examples/workflows)), with Zig errors
(`wk.workflow.Error`: `Unknown`, `Finished`, `Call`, `Refused`; details in
`lastError()`):

```zig
const orders = wk.workflow.Client.init("orders");

var status = try orders.start("order-42", "item=book"); // or .status(id), .cancel(id)
defer status.deinit(); // status.state, .wake_at, .waitingFor(i), .output, .failure
try orders.sendEvent("order-42", "approved", "");
```

The guide is [Workflows](https://github.com/WasmKeep/wasmkeep/blob/main/docs/workflows.md#zig); the jobs app's
order routes use it.

Examples: [counter](https://github.com/WasmKeep/wasmkeep/tree/main/examples/zig-counter),
[chat room](https://github.com/WasmKeep/wasmkeep/tree/main/examples/zig-chat-room),
[jobs](https://github.com/WasmKeep/wasmkeep/tree/main/examples/zig-jobs),
[sharded key-value](https://github.com/WasmKeep/wasmkeep/tree/main/examples/zig-sharded-kv).

## Tests in which a node dies

[`test_kit.zig`](test_kit.zig) runs your project on a real node, in `zig test`, and kills the node
before or after a save of an actor that you name: `withApp`, `nodeDies`, `sendUntilAnswered`,
and `everyDeath`, which tries each. It is for your machine, not for a component, and a module of
its own: `zig test --dep test_kit -Mroot=deaths.zig -Mtest_kit=PATH/test_kit.zig`. See
[test what a death leaves](../../docs/build/testing.md).

## License

Apache-2.0; see `LICENSE` and `NOTICE`. WasmKeep is alpha.
