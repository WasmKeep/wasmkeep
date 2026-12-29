# @wasmkeep/sdk: WasmKeep actors in TypeScript

Write [WasmKeep](https://github.com/WasmKeep/wasmkeep) actors in TypeScript (or JavaScript). An
actor is a module whose default export is `defineActor({...})`:

```ts
import { defineActor, storage, alarms, sockets, actors, json } from "@wasmkeep/sdk";

export default defineActor({
  // Once per deployed version, before any other event: create tables here.
  init() {
    storage.exec("CREATE TABLE IF NOT EXISTS hits (at INTEGER NOT NULL)");
  },

  // One HTTP request at a time, in arrival order: no locks needed.
  fetch(req) {
    storage.exec("INSERT INTO hits (at) VALUES (?)", Date.now());
    const [{ n }] = storage.query("SELECT count(*) AS n FROM hits");
    return json({ hits: n, path: req.path });
  },

  // The alarm set with alarms.set(...) fired (at least once).
  alarm() {},

  websocket: {
    open(conn, path) { sockets.send(conn, "welcome"); },
    message(conn, data) { sockets.broadcast(data); },
    close(conn, code, reason) {},
  },
});
```

## Install

```bash
npm install @wasmkeep/sdk
```

You need Node.js 22 or later (CI tests with 22) and npm. The package
carries the WIT files of the `wasmkeep:actor` world and provides the
`wasmkeep-ts` command, which builds the actor above into a component. To
run the result you need the `wasmkeep` server:
[install a release](https://github.com/WasmKeep/wasmkeep#install) of the
same version as the package.

Save the actor above as `src/index.ts`, then, in the project where the
package is installed:

```bash
npx wasmkeep-ts build src/index.ts -o actor.wasm   # QuickJS; --engine starlingmonkey for Web APIs
wasmkeep serve --actor hits=actor.wasm
curl localhost:8080/actor/hits/alice
```

The package has the version of the WasmKeep server it is released with. The
interface it binds to, `wasmkeep:actor@0.2.0`, is versioned on its own.
WasmKeep is alpha.

In a clone of the repository, the
[TypeScript examples](https://github.com/WasmKeep/wasmkeep/tree/v0.27.0/examples/ts-counter)
depend on the SDK by path instead (`"@wasmkeep/sdk": "file:../../sdks/typescript"`,
after `npm ci` in `sdks/typescript`).

## API

| | |
| --- | --- |
| `storage.exec(sql, ...params)` | run a statement, return rows changed; a safe integer binds as an integer, any other number as a real (as `db.Client` binds it), a `bigint` as an integer |
| `storage.execDurable(sql, ...params)` | same, returns once the write is durable (replicated in a cluster) |
| `storage.query(sql, ...params)` | rows as objects (every column an own field, `__proto__` too); integers beyond 2^53 come back as `bigint` |
| `storage.deleteSelf()` | delete this actor when the event ends |
| `storage.deleteSelfDurable()` | delete this actor now; returns once the delete is durable (throws `SqlError`) |
| `storage.flush()` | returns once every write committed so far is durable (throws `SqlError`) |
| `alarms.set(at)`, `alarms.get()`, `alarms.clear()` | the actor's alarm (ms since epoch or a `Date`) |
| `env.get(name)` | the class's configuration value or secret (`deploy --config`, `secrets set`, `serve --env`; last wins; see [`env`](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/reference/api.md#interface-env)), or `undefined` |
| `actors.selfAddress()` | this actor's address: `{ tenant, class, name }` |
| `actors.call("class/name", { method, path, headers, body })` | call another actor, wherever it runs |
| `actors.callMany([["class/name", request], ...])` | up to 16 calls at once: one entry per call, in input order, a response or the `CallError` it failed with (returned, not thrown) ([ADR 0025](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/adr/0025-calling-several-actors-at-once.md)) |
| `actorClient()`, `defineOperation`, `codec` | typed operation contracts and a typed client over `actors.call` and `actors.callMany`, with run-time checks and a structured error envelope (`problem(status, code, message)`) ([below](#typed-actor-clients)) |
| `sockets.send(conn, data)`, `sockets.trySend(conn, data)` (`"ok"`, `"gone"` or `"backpressure"`), `sockets.broadcast(data, except?)`, `sockets.close(conn)`, `sockets.connections()` | WebSockets held by the host, open across hibernation |
| `json(value, status?)` | a JSON response |
| `caller(req)` | who sent the request: `{ kind: "front" }`, `{ kind: "actor", address }` or `{ kind: "outside" }` (see [Writing a front](#writing-a-front)) |
| `host(req)`, `scheme(req)`, `unavailable(err)` | the request's authority, `"https"` or `"http"`, and the answer to a failed call (see [Writing a front](#writing-a-front)) |
| `kv.Client.onMap(class, map)` | reshardable KV: exact bigint versions, shape/snapshot/directory routes, and `shard.Admin`; the class is a component of the release ([usage](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/adr/0049-sharding-on-the-directory.md#10-the-api)) |
| `new kv.Client(class, shards)` | key-value over Rust shard actors: `get`, `getFresh`, `put`, `putWith`, `compareAndSet`, `delete`, `deleteIf`, `list`, `withReadCache` |
| `new queue.Client("class/name")` | a Rust queue actor: `send`, `sendDelayed`, `sendBatch`, `lease`, `ack`, `retry`, `settle`, `stats`, `deadLetters`, `deadLettersAfter`, `deleteDeadLetters` |
| `queue.isDelivery(req)`, `queue.handleDelivery(req, handle)` | answer a queue's push delivery, one outcome per message |
| `http.fetch(url, { method, headers, body, timeoutMs, limit })` | outbound HTTP, synchronously: `{ status, headers, body, text(), json() }`; throws `http.FetchError` when there is no response, or when its body breaks before its end (`incomplete body`; a body longer than `limit`, 16 MiB by default, is cut to it without an error). Works on both engines (QuickJS has no `fetch`, and StarlingMonkey's is asynchronous) |
| `http.fetchAll([{ url, ...options }, ...])` | several outbound requests at once, waited for together: one `{ ok: true, response }` or `{ ok: false, error }` per request, in input order ([below](#several-outbound-requests-at-once)) |
| `new db.Client(address, { migrations })` | a database kept by one actor: the client of a release's `db.wasm` (`query`, `exec`, `batch`, `read`) ([below](#a-database-kept-by-one-actor)) |
| `workflow.define(fn, config)`, `new workflow.Client(class)` | durable workflows: `wf.step`, `wf.sleep`, `wf.waitForEvent` ([guide](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/workflows.md#typescript)) |

**The classes behind a sharded map, a counting tree, a big room and a database are components of the release,** in Rust:
`sharded-kv.wasm`, `directory.wasm`, `map-operator.wasm`, `tree.wasm`, `big-room.wasm` and `db.wasm`. This SDK has their
clients. Its own (`kv.defineMapped`, `directory.define`, `aggregate.define`, `broadcast.define`, `db.define`) went in
0.22: a build that calls one says what to deploy instead.

After a restore, `new shard.Operator("kv", "users")` checks and repairs a map through `map-operator.wasm`: `check(5n)`
says in words what to do next, and `repair(5n)` stops with `newer` when shards have rows that the map leaves behind:
export them, then call it again with `accept`.

SQL errors throw `SqlError` (with `kind`), failed calls throw `CallError`.
A `fetch` handler returns a string, bytes, or `{ status, headers, body }`;
an exception becomes a 500. `req.bytes()`, `req.text()` and `req.json()`
read the whole request body (up to the host's 16 MiB). `req.bytes(limit)`
and `req.text(limit)` return `undefined` for a body longer than `limit`
bytes, having read at most `limit + 1` of it: check a size this way, as a
chunked body has no `Content-Length` to check first
(`const body = req.bytes(1000); if (body === undefined) return { status: 413 };`).

Headers are ordered pairs and names compare without case. `req.fields`,
`actors.call(...).fields` and `http.fetch(...).fields` are a `HeaderList`:
`get(name)` is the first value, `getAll(name)` every value in order,
`append`, `set` (replaces all) and `delete`. A response may add
`headerList: [["set-cookie", "a=1"], ["set-cookie", "b=2"]]` (or give a
list value in `headers`, for `actors.call` and `http.fetch`); `Set-Cookie`
is never joined with a comma. The older `headers` records hold the first
value of each name, and are deprecated: use `fields`.

## Typed actor clients

Describe an operation once, in a file both sides import, and call it with
types that are checked at run time:

```ts
import { codec, defineOperation, urlPath } from "@wasmkeep/sdk/contracts";
import { actorClient } from "@wasmkeep/sdk";

const addItem = defineOperation({
  name: "cart.addItem",
  method: "POST",
  path: (i) => urlPath`/items/${i.sku}`,
  input: codec.object({ sku: codec.string(), qty: codec.integer() }),
  output: codec.object({ count: codec.integer() }),
  errors: { "cart.out_of_stock": codec.object({ left: codec.integer() }) },
});

const r = actorClient().call("cart/alice", addItem, { sku: "A1", qty: 2 });
if (r.ok) r.value.count;
else if (r.failure.kind === "declared") r.failure.details.left;
```

`@wasmkeep/sdk/contracts` imports no host module, so a contract file loads in
an actor, a front, a test or plain Node. A call returns a result and never
throws for what the callee or the network did; `client.batch` sends several
at once over `callMany` and keeps order and the limit of 16. Actors can answer
failures with `problem(409, "code", "message", details)`, an opt-in envelope
the Rust SDK reads and writes too. The raw `actors.call` stays. See `docs/typed-clients.md` in the
repository (the typed clients guide).

## Several outbound requests at once

A handler is synchronous, so `http.fetch` waits for its answer, and
`Promise.all` over StarlingMonkey's own `fetch` cannot be awaited (the
handler returns before the answers come). `http.fetchAll` sends a batch
at once and waits for all of it, on both engines:

```ts
import { defineActor, http } from "@wasmkeep/sdk";

export default defineActor({
  fetch(req) {
    const results = http.fetchAll([
      { url: "https://a.example/price" },
      { url: "https://b.example/price", timeoutMs: 2000 },
    ]);
    return results.map((r) => (r.ok ? r.response.text() : r.error.message)).join("\n");
  },
});
```

Each result is what `http.fetch` would return or throw, in input order;
one failure does not fail the others. The requests are open together,
their responses and bodies read as they come, so the batch takes about as
long as its slowest request. Request bodies are written one after the
other. The host lets an actor have 16 requests open at once: past 16, the
rest start as earlier ones finish.

## Writing a front

A front is an app's stateless `wasi:http` component
([ADR 0023](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/adr/0023-the-front.md)):
it receives every request outside `/actor/` and `/_wasmkeep/`, routes,
signs users in, and calls the app's actors with `actors.call` as an inside
caller, so it reaches `internal` classes. It targets the
`wasmkeep:actor/front` world (`actors` and `env`, no storage, alarms or
WebSockets): import from `@wasmkeep/sdk/front`, whose default export is a
`defineFront({ fetch })`, and build with `--world front`.

```ts
import { actors, defineFront, unavailable } from "@wasmkeep/sdk/front";

export default defineFront({
  fetch(req) {
    try {
      return actors.call("todos/alice", { path: "/" }).text();
    } catch (e) {
      return unavailable(e);
    }
  },
});
```

```bash
npx wasmkeep-ts build src/index.ts --world front -o front.wasm
wasmkeep serve front.wasm --actor todos=todos.wasm --front-env front.env
```

`@wasmkeep/sdk/front` has every client that `@wasmkeep/sdk` has (`kv`, `queue`,
`workflow`, `db`, `directory`, `shard`, `room`, `aggregate`), without the classes
that serve them. It also has `actors`, `env`, `CallError`, `json`, `http`
and the request helpers, which `@wasmkeep/sdk` exports too, for actors:

- `caller(req)`: from the `x-wasmkeep-caller` header the host sets. A
  client cannot set it: the host removes it from what clients send, and
  from what guests send on `actors.call`. Only the exact value
  `<tenant>/_front/main` is the front; any value the host never sends is
  `outside`. An actor answers its front only with
  `if (caller(req).kind !== "front") return { status: 403, body: "forbidden\n" }`,
  which keeps a sensitive class closed if it is ever deployed `open`.
- `host(req)`: the request's authority (`req.authority`), the client's
  `Host`; behind a proxy, only if the proxy passes it. The client chooses
  it, unvalidated: escape it where it goes (HTML, JSON).
- `scheme(req)`: `"https"` when the first `X-Forwarded-Proto` value is
  `https`, else `"http"`. A client can send that header too, so it is only
  as good as the proxy in front of the node, which must replace it: use it
  for links and redirects, never to decide what a request may do.
- `unavailable(err)`: `503` with `Retry-After: 1` for a `CallError` of kind
  `failed` or `timeout`, `500` for anything else, with a generic body (log
  the detail; do not send it to the client).

Sockets through the front (ADR 0027,
`docs/adr/0027-sockets-through-the-front.md`), from
`@wasmkeep/sdk/front` only:

- `isWebSocket(req)`: the host marked the request as a client's WebSocket
  upgrade (`x-wasmkeep-upgrade`, which a client cannot send).
- `handOff(cls, name, path)`: the answer that has the host open that
  socket on actor `cls/name` as an inside caller, so the class can be
  `internal`; its `websocket.open` receives `path`. Check the client's
  token and the name first: an `internal` room trusts what the path says.
  If the room refuses, the client gets a 403 with the room's error. The
  host strips the `x-wasmkeep-` range from every outbound `fetch` answer,
  so an upstream's answer passed on cannot hand a socket off.

```ts
if (req.path.startsWith("/rooms/") && isWebSocket(req)) {
  const user = signedIn(req); // your own check
  if (!user) return { status: 401 };
  return handOff("room", roomName, `/ws?user=${encodeURIComponent(user)}`);
}
```

Channels (ADR 0050) carry several actors over one socket.
The front accepts the socket with `acceptChannels(req, paths, keep)` when
`isChannelHandshake(req)`, then decides each channel, which reaches it as
a request `isChannel(req)` is true for (`isWebSocket` is false for it):

```ts
if (req.path === "/channels" && isChannelHandshake(req)) {
  if (!signedIn(req) || !allowedOrigin(req)) return { status: 401 };
  return acceptChannels(req, ["/rooms/*", "/inbox"], ["cookie"]);
}
if (req.path.startsWith("/rooms/") && isChannel(req)) {
  const user = signedIn(req); // the kept cookie, checked again now
  if (!user) return { status: 401 };
  return handOff("room", roomName, `/ws?user=${encodeURIComponent(user)}`);
}
```

In the browser, `@wasmkeep/sdk/channels-client` speaks the protocol: one
`ChannelClient` per page, one `subscribe(path, handlers)` per channel. Each
channel has its own windows and credit, closes and subscribes again on its
own (`4801`, `4802`, `1012`, `1013` and a lost socket resubscribe, with
the room's delays), moves to a new socket after `going` (every callback
carries the socket's generation), and falls back to one plain socket per
channel at `plain(path)` for five minutes when the node does not select
the protocol:

```ts
import { ChannelClient } from "@wasmkeep/sdk/channels-client";
const client = new ChannelClient({
  url: "wss://app.example/channels",
  plain: path => `wss://app.example${path}`,
});
const lobby = client.subscribe("/rooms/lobby", {
  onMessage: (data, generation) => render(data),
  onRefused: (status, reason) => console.warn(status, reason),
});
lobby.send("hello");
```

A front's `fetch` that throws answers a generic 500, and the error goes to
the log. Validate any name taken from a request before using it in an
address: each new name is a new actor with its own database.
[`examples/ts-todo-front`](https://github.com/WasmKeep/wasmkeep/tree/v0.27.0/examples/ts-todo-front)
is a front over the `todos` class of
[`examples/todo-front`](https://github.com/WasmKeep/wasmkeep/tree/v0.27.0/examples/todo-front).

## Key-value and queues

`kv` and `queue` are the clients of the Rust SDK's key-value and queue
patterns ([guide](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/kv-and-queues.md#typescript),
[ADR 0015](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/adr/0015-kv-and-queues-as-sdk-patterns.md)). Only
the fixed-count client side is in TypeScript: the fixed-count shard and queue classes are deployed
as the Rust components from [`examples/jobs`](https://github.com/WasmKeep/wasmkeep/tree/v0.27.0/examples/jobs)
(`examples/jobs/kv` as class `kv`, `examples/jobs/queue` as class `queue`,
which a release carries already built as `kv.wasm` and `queue.wasm`, or a
Rust queue class of your own for other settings). The protocol and
the shard hash match the Rust clients byte for byte.

```ts
import { defineActor, kv, queue } from "@wasmkeep/sdk";

const store = new kv.Client("kv", 4).withReadCache(60_000);
const jobs = new queue.Client("queue/jobs");

export default defineActor({
  fetch(req) {
    if (queue.isDelivery(req)) {
      return queue.handleDelivery(req, (_queue, m) => {
        store.put(`job:${m.id}`, m.body);
        return "ack";                      // or "retry", or { retryAfterMs: 500 }
      });
    }
    const version = store.put("greeting", "hello");
    try {
      store.compareAndSet("greeting", version, "hi");
    } catch (e) {
      if (e instanceof kv.KvError && e.kind === "conflict") return { status: 409, body: "moved\n" };
      throw e;
    }
    return `job ${jobs.send(req.bytes())}\n`;
  },
});
```

Versions, ids and times are `number`s; failures throw `kv.KvError` or
`queue.QueueError` with a `kind` (`conflict`, `key-too-long`, `call`,
`refused`, ...). [`examples/ts-jobs`](https://github.com/WasmKeep/wasmkeep/tree/v0.27.0/examples/ts-jobs) runs against
the Rust classes; the differences from the Rust API are listed in the
[guide](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/kv-and-queues.md#typescript).

## A database kept by one actor

`db` makes one actor the owner of an app's shared tables, like a
Cloudflare D1 database
(the guide is `docs/database.md` in the repository, the design ADR 0029).
Its class is a release's `db.wasm`: deploy it `internal`. Any other actor of the app brings the
schema and sends SQL, with every value bound:

```ts
import { db } from "@wasmkeep/sdk";

const main = new db.Client("db/main", {
  migrations: ["CREATE TABLE todos (id INTEGER PRIMARY KEY, text TEXT NOT NULL)"], // only ever append
});
main.exec("INSERT INTO todos (text) VALUES (?1)", ["buy milk"]);         // rows changed, durable
const { columns, rows } = main.query("SELECT id, text FROM todos");      // rows: arrays of values
db.objects({ columns, rows });                                           // [{ id, text }, ...]
main.batch([                                                             // all kept, or none
  { sql: "DELETE FROM todos WHERE id = ?1", params: [1] },
  { sql: "SELECT COUNT(*) FROM todos", rows: true },
]);
```

**Never pass SQL text from a request to the client**: write it in code
and bind values as parameters. Each request is one transaction (a read is
always rolled back, a write commits durably), statements that control the
transaction are refused, and requests are capped (`limits`). Failures
throw `db.DbError` with a `kind` (`sql`, `not-allowed`, `too-large`,
`call`, `refused`). A safe integer binds as an integer, any other number
as a real (`{ tag: "real", val: 2 }` for a whole one); integers past 2^53
come back as `bigint`. The wire format is the Rust SDK's byte for byte:
either talks to the other
(`examples/ts-db` in the repository).

## PostgreSQL

`@wasmkeep/sdk/pg` reaches an external PostgreSQL through a binding the
app declares in `[connections]` (the guide is `docs/connect-postgres.md`
in the repository, the design ADR 0032). The node holds
the URL and its password; the code names the binding. Actors and fronts
alike:

```ts
import * as pg from "@wasmkeep/sdk/pg";

const rows = pg.query("main", "SELECT id, total FROM orders WHERE customer = $1", [customer]);
pg.objects(rows);                                     // [{ id: 1n, total: "12.50" }, ...]
pg.exec("main", "DELETE FROM carts WHERE customer = $1", [customer]);       // rows changed
pg.batch("main", [                                    // one transaction: all kept, or none
  pg.execStmt("INSERT INTO orders (key, customer) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING", [key, customer]),
  pg.queryStmt("SELECT customer FROM orders WHERE key = $1", [key]),
], { timeoutMs: 500 });
```

- **Its own module**, never re-exported by `@wasmkeep/sdk` or
  `@wasmkeep/sdk/front`: `wasmkeep-ts build` builds a component that does
  not import it for a world without `wasmkeep:connect`, so it links on a
  node of any release.
- **Parameters**: `null` and `undefined` are NULL, a boolean `bool`, a
  whole number up to 2^53 - 1 `int8`, any other number `float8`, a
  `bigint` `int8`, a string `text` (cast where the statement says,
  `$1::inet`), bytes `bytea`, a `Date` `timestamptz`; `pg.numeric`,
  `pg.uuid`, `pg.json`, `pg.date`, `pg.time`, `pg.timestamp`,
  `pg.timestamptz`, `pg.int16`, `pg.int32`, `pg.float32` and `pg.float64`
  name the others.
- **Rows**: `{ columns: [{ name, typeOid }], rows }`; `int8` and
  `timestamptz` (microseconds since the epoch) come back as `bigint`,
  `int2`, `int4` and floats as numbers, `numeric` as exact text, `bytea`
  as a `Uint8Array`, the rest as text. `pg.get(rows, i, "name")` and
  `pg.objects(rows)` take the first column of a repeated name.
- **Errors** throw `pg.PgError`, with `kind` (`sql`, `not-allowed`,
  `unavailable`, `timeout`, `unknown-outcome`, `too-large`), `sqlstate`
  and `statement` for `sql`, and two answers: `safeToRetry` (nothing of
  the call reached the server: `unavailable`) and `unknownOutcome` (what
  it changes may have been kept: `timeout`, `unknown-outcome`, and
  `too-large` after `query` or `exec`; after `batch`, nothing was kept).
- **Transactions across calls** are `@wasmkeep/sdk/pg-transactions`,
  a module of its own so that only a component that uses them imports
  `wasmkeep:connect/postgres-transactions` (deployed once every node
  carries it): `const tx = pgTransactions.begin("main")`, `tx.query`,
  `tx.exec`, then `tx.commit()` or `tx.rollback()`; `tx.close()` (or
  `using`) rolls back one not committed. One open per event, and no plain
  `pg.query`, `exec` or `batch` on its binding meanwhile; at most the
  binding's `transaction-timeout-ms` (5 s by default, at most 10 s),
  never past the event, after which every call on it throws `timeout`; a
  lost `COMMIT` answer is `unknown-outcome`; refused on a `read-only`
  binding. The guide's "Transactions across calls" says what holds.

**The host never sends a statement twice**, and an event can run again
(a client's retry, an alarm, a failover), so a write must be safe to run
twice: key it with a unique column and `ON CONFLICT DO NOTHING`, with a
key from the caller's request (never a counter in the actor's database),
and make every statement of a batch keyed. `examples/ts-pg` shows one. The
Rust SDK's `pg` module has the same functions, and both pass the same
vectors (`crates/wasmkeep-sdk/src/pg/*-vectors.txt`).

## Redis and Valkey

`@wasmkeep/sdk/redis` reaches an external Redis or Valkey through a
binding of `kind = "redis"` in `[connections]` (the guide is
`docs/connect-redis.md` in the repository). Actors and
fronts alike:

```ts
import * as redis from "@wasmkeep/sdk/redis";

redis.command("cache", ["SET", `session:${id}`, token, "NX", "EX", 3600]);  // { tag: "status", val: "OK" }, or nil
redis.asString(redis.command("cache", ["GET", `session:${id}`]));         // the text, or undefined
const [a, b] = redis.pipeline("cache", [["INCR", "a"], ["GET", "b"]]);       // one round trip, not atomic
redis.atomic("cache", [["INCR", "visits"], ["EXPIRE", "visits", 60]], { timeoutMs: 500 }); // MULTI ... EXEC
```

- **Its own module**, never re-exported by `@wasmkeep/sdk` or
  `@wasmkeep/sdk/front`: a component that does not import it imports no
  `wasmkeep:connect/redis`, and one that calls Redis without PostgreSQL
  imports no `postgres`.
- **Arguments**: strings (sent as UTF-8), bytes, and numbers or `bigint`s
  (sent as their decimal text).
- **Replies**: a tree of `{ tag, val }` values: `nil`, `status` (text),
  `integer` (`bigint`), `bulk` (a `Uint8Array`, as the server stored it),
  `array`, `map` (pairs), and `error` (inside an array, as a script's
  table can hold); `double` and `boolean` are RESP3's. `redis.asString`,
  `asBytes`, `asInteger`, `asArray` and `isNil` read one kind each.
- **`pipeline` and `atomic`** answer one result per command, `{ ok: true,
  value }` or `{ ok: false, error }` with the server's error: that
  command's alone, the others ran. As in Redis, a command of an `atomic`
  that fails at run time does not undo the others.
- **Errors** throw `redis.RedisError`, with `kind` (`server`, for
  `command`, when the server answered an error; `not-allowed`,
  `unavailable`, `timeout`, `unknown-outcome`, `too-large`) and two
  answers: `safeToRetry` (nothing of the call reached the server:
  `unavailable`) and `unknownOutcome` (what it changes may have happened:
  `timeout`, `unknown-outcome`, `too-large`, and `server` only for `EVAL`,
  `EVALSHA`, `EVAL_RO`, `EVALSHA_RO`, `FCALL` and `FCALL_RO`). A script or
  function can write before returning an error. A plain command that
  returns a server error did not run.

Blocking commands, the subscribe family, `MULTI`, `SELECT`, `CLIENT` and
the administrative commands are refused before anything is sent. **The
host never sends a command twice**: key a write that may be retried
(`SET key value NX`, or a script that checks and writes in one step).
`examples/ts-redis` shows one. The Rust SDK's `redis` module has the same
functions.

## MySQL

`@wasmkeep/sdk/mysql` reaches an external MySQL or MariaDB through a
binding of `kind = "mysql"` in `[connections]` (the guide is
`docs/connect-mysql.md` in the repository). The shape of
`@wasmkeep/sdk/pg`, with `?` parameters:

```ts
import * as mysql from "@wasmkeep/sdk/mysql";

const rows = mysql.query("main", "SELECT id, total FROM orders WHERE customer = ?", [customer]);
mysql.objects(rows);  // [{ id: 7n, total: "12.50" }]: every integer a bigint, DECIMAL as text
const { changed, lastInsertId } = mysql.exec("main",
  "INSERT IGNORE INTO orders (idempotency_key, customer) VALUES (?, ?)", [key, customer]);
mysql.batch("main", [mysql.execStmt("UPDATE stock SET n = n - 1 WHERE item = ?", [item])]);
```

- **Its own module**, imported only by a component that calls it.
- **Parameters**: `null`, booleans (1 or 0), numbers (a whole one as a
  `BIGINT`), `bigint`s (unsigned above 2^63 - 1), strings, bytes, `Date`s
  (a `DATETIME` in UTC), and typed values (`mysql.decimal("12.50")`,
  `json`, `date`, `time`, `datetime`, `uint64`, `float32`).
- **Values read**: `null`, `bigint` for every integer, `number` for `FLOAT`
  and `DOUBLE`, `Uint8Array` for binary strings, and strings for the rest
  (`DECIMAL` exact, dates and times in ISO 8601, UTC).
- **Errors** throw `mysql.MysqlError`: `kind` as `pg`'s, with the MySQL
  error number (`code`) and `sqlstate` for `sql`, and the same
  `safeToRetry` and `unknownOutcome`.

The host never sends a statement twice: key a write that may be retried
(`INSERT IGNORE` on a unique key from the caller's request). The Rust
SDK's `mysql` module has the same functions.

## NATS

`@wasmkeep/sdk/nats` reaches an external NATS server or cluster through a
binding of `kind = "nats"` in `[connections]` (the guide is
`docs/connect-nats.md` in the repository): publish, and
request with one reply. No subscribe.

```ts
import * as nats from "@wasmkeep/sdk/nats";

nats.publish("events", "orders.created", JSON.stringify({ id: 42 })); // the server has it
const ack = nats.publishToStream("events", "orders.created", JSON.stringify({ id: 42 }), {
  headers: { "Nats-Msg-Id": key },
}); // { stream, sequence (a bigint), duplicate }
const reply = nats.request("events", "pricing.quote", "sku-1");
nats.text(reply); // nats.header(reply, "Content-Type")
```

- **Its own module**, imported only by a component that calls it.
- **Payloads** are strings (UTF-8) or bytes; headers an object or a list
  of pairs.
- **Errors** throw `nats.NatsError`: `server`, `no-responders` (a bare
  503), `jetstream` (with `code` and `errCode`), and the connector kinds
  `pg`'s have, with `safeToRetry` and `unknownOutcome`. Retry `no-responders`
  only if your services never send a bare 503 themselves.

The host never sends a message twice: key a publish into a stream that
may be retried with a `Nats-Msg-Id` header. The Rust SDK's `nats` module
has the same functions.

## How it works

`wasmkeep-ts build` bundles your code with esbuild and turns it into a
WebAssembly component (via `jco componentize`) with one of two JavaScript
engines, pre-initialized with your bundle:

- **QuickJS**, the default ([QuickJS-ng](https://github.com/quickjs-ng/quickjs)
  through componentize-qjs, shipped with the pinned jco): components of
  about 1.7 MB and about 0.75 MB of memory per resident actor, but few Web
  APIs: no `URL`, `fetch`, timers or streams. The SDK supplies
  `crypto.randomUUID` and `crypto.getRandomValues`,
  UTF-8 `TextEncoder`/`TextDecoder` and a `console` writing to stdout and
  stderr, as on the other engine; the node logs both
  ([what actors print](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/monitoring.md#what-actors-print)).
- **StarlingMonkey**, with `--engine starlingmonkey`
  ([ComponentizeJS](https://github.com/bytecodealliance/ComponentizeJS)):
  those Web APIs, and faster on JavaScript-heavy code, for components of
  about 13 MB and about 4.6× the memory per resident actor. Its engine,
  SpiderMonkey, is MPL-2.0: a component built this way contains it, so
  distributing the component requires making SpiderMonkey's source
  available ([legal](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/legal.md)).

**Make ids, tokens and anything random in a handler,** not at the top of a module: that code runs
once, at the build, and every actor and request would have its result. Use `crypto` for a secret,
never `Math.random`
([more](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/languages.md)).

Code that uses a global QuickJS lacks fails with an error that says to
build with `--engine starlingmonkey`: at build time if module code uses
it, otherwise from the handler that does. The first load of a component
on a node compiles it (cached afterwards). See
[TypeScript engines](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/languages.md#typescript-on-quickjs) for the
measurements and the full list.

## Tests in which a node dies

`@wasmkeep/sdk/test-kit` runs your project on a real node, in Node's test runner or another, and
kills the node before or after a save of an actor that you name: `TestApp.start`, `nodeDies`,
`fetchUntilAnswered`, and `everyDeath`, which tries each. See [test what a death leaves](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/build/testing.md).

## Type-checking your actor

The package ships its TypeScript sources and the declarations of the host
interfaces, with no compiled `.d.ts`: `tsc` checks the SDK's sources with
your project's options. The options the SDK is written for are in
[`examples/ts-counter/tsconfig.json`](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/examples/ts-counter/tsconfig.json):
`"moduleResolution": "Bundler"`, the `ES2022` and `ESNext.Disposable`
libraries, and `"types": []`. Copy that file, add `typescript` to your
devDependencies (the SDK is checked with 7.0.2), and run
`npx tsc --noEmit`. `wasmkeep-ts build` does not type-check.

## Developing the SDK

In a clone of the repository, not from the installed package: `npm run sync` copies the WIT world from `crates/wasmkeep-wit` and regenerates
`types/`; CI fails if they differ from the committed copies. `npm run check`
type-checks the SDK and its tests. `npm run build` also bundles five of the
public entries (the main one, `front`, `blobs`, `contracts` and `room-client`)
without emitting files (the package ships sources). `npm test` runs the unit tests (the kv
and queue framing, the shard hash against values from the Rust SDK, and the
clients against fake actors) with node's test runner, bundled by esbuild;
no other dependency.

`scripts/pack-test.sh` checks the package as another project gets it: it
runs `npm pack`, installs the tarball into an empty directory outside the
repository with a copy of `examples/ts-counter`, builds the actor on both
engines and runs `tsc --noEmit`. CI runs it; the script publishes nothing.

The package pins `@bytecodealliance/jco` and `esbuild` to exact versions
and ships no `npm-shrinkwrap.json`: what those two depend on is resolved
when the package is installed, within the ranges they declare.

The build dependencies currently override `@bytecodealliance/jco-std`'s
`minimatch` to 11.0.10 for
[GHSA-g3hv-75wg-m249](https://github.com/advisories/GHSA-g3hv-75wg-m249), while
keeping jco 1.43.0. Remove the override when jco's dependency tree includes a
patched minimatch. Do not apply the suggested jco downgrade from `npm audit fix`.

`npm audit` also reports advisories for `tar` 7, reached through
jco, ComponentizeJS and `@bytecodealliance/weval`. Only `weval` uses it, to
unpack its own binary from its GitHub release, and only when
`jco componentize --aot` runs: `wasmkeep-ts build` never passes `--aot`, so
building an actor does not run that code, though running
`jco componentize --aot` yourself does. The fixed `tar` 8 cannot be forced
in: weval 0.5.1's unpacking fails with it. weval has removed `tar`
([bytecodealliance/weval#39](https://github.com/bytecodealliance/weval/pull/39));
once a release with that change is published, a fresh install no longer
pulls `tar` in, and this lockfile is refreshed.

Run `npm ci` in this SDK directory before building the repository's linked
TypeScript examples. npm applies overrides only from the installation root,
so a project that installs the package does not get this one: the build
works without it, and `npm audit` reports the advisory there. To apply it
in your project until the upstream dependency is fixed, put the same
override in your root `package.json`:

```json
{
  "overrides": {
    "@bytecodealliance/jco-std": {
      "minimatch": "11.0.10"
    }
  }
}
```

## Directory (ADR 0040, R1)

Deploy `directory.wasm` of a release as an internal class. Each actor holds one
map. `new directory.Client("class/name")` provides `create`, `lookup`,
`entries`, `change` (a `kind: "split"` or `kind: "merge"` request), and
`delete`. `directory.point(key)` accepts bytes or a UTF-8 string.

Points, bounds and versions are `bigint`; an absent `entry.hi` means 2^64.
`lookup` returns `{ entry, version }`, where `version` is the map version
and `entry.version` is its last change. The creator owns mutations; any
inside caller may read. `DirectoryError` carries the status and, on a
409, the current version. Maps hold at most 4,096 ranges and metadata is
at most 1 KiB per range. Targets and nonempty operation ids are capped at
1 KiB of UTF-8 each. Changes are durable transactions. Retry an unknown
outcome with the same op id **before submitting another change**: only
the latest operation's result is retained. The Rust SDK speaks the same
binary protocol and uses the same point hash.

Rooms are in `room` and `broadcast` (below), not in this module.

## Aggregation trees (ADR 0047, preview)

A total that many callers add to is one hot actor. `aggregate` splits it:
many **leaf** actors each take a share of the adds, keep a small sum and pass
it up every couple of seconds to a **sum** actor, the root, which holds the
total a little late. Deploy a release's `tree.wasm` as both classes and its
`directory.wasm` as the directory's
([guide](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/designing-for-hot-actors.md#add-into-an-aggregation-tree)).

```ts
import { aggregate } from "@wasmkeep/sdk";

const views = new aggregate.Client("views", { route: { leaves: 64 } });
views.setup(64);                                          // once, or to grow
views.add(userId, [["total", 1n], ["page:42", 1n]]);      // amounts are bigint
views.addDurable(userId, [["paid", 250n]]);               // answered once in the bucket
const [total] = views.read(["total"]);                    // { count, sum } | undefined
const { entries, more } = views.list("page:", undefined, 100);
```

A series is a name (1 to 128 bytes, no control character) with a `count` of
adds and a signed 64-bit `sum`; both saturate, and the root's `stats()` counts
each time one did. An `add` takes at most 64 amounts. The `route` is
`{ leaves: n }` (one call per add), `{ snapshot: map }` (a copy of the
directory's map) or `{ directory: true }` (a lookup first); routing decides
only how evenly the leaves are loaded, never what is counted. From a front,
import the client from `@wasmkeep/sdk/front`. `AggregateError` has a `kind`:
`full`, `forbidden`, `conflict`, `invalid`, `storage` or `call`.

Reads are eventual (2 to 4 s late at the defaults). A plain add can be lost
with its leaf's node, like any batched write; a sealed batch is applied once.
A retried add can count twice. The Rust SDK speaks the same wire and passes the
same vectors. `examples/ts-page-views` in the repository runs it.

**A tree that a TypeScript node of 0.16.0 stopped** (batches of up to 1,024 series, which it could not apply within the
CPU budget): give both classes `tree.wasm`. If it does not drain, raise the nodes' `--cpu-budget-ms` to about 1,000 until
it has.

### Room core (ADR 0040, R2)

Deploy a release's `big-room.wasm` as the internal classes `room`, `pusher`, `edge` and `relay`, and its
`directory.wasm`
([guide](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/designing-for-hot-actors.md#use-the-reconnecting-room-for-one-ordered-stream)).
A stateless front imports `broadcast` from `@wasmkeep/sdk/front` and uses
`new broadcast.Client("room/name")`. It authorizes HTTP publishes and
`GET /history?after=e.n` requests before calling `publish` or `history`.
Positions and timestamps are `bigint`; preserve their precision when mapping
them to the application's HTTP representation. History returns `lost`,
`reset`, `more`, the head and individually positioned messages; continue a
page from its last message's position. The internal binary protocol matches
Rust.

For the browser, answer `room.historyJSON(after, limit)` as the response
body (`content-type: application/json`): the room renders the page's JSON
itself, in SQLite, byte for byte what
`JSON.stringify(broadcast.historyJSON(room.history(after, limit)))` makes,
so the front's cost does not grow with the page. Its pages hold at most
256 messages and about 64 KiB of bodies (at least one message, `more` when
cut). Clamp a `limit` query parameter to 1..256 and pass it on: the
browser's `RoomClient` halves it after a 5xx. A room of an earlier release
has no such operation; the front then converts the binary page itself.
Numbers above 2^53 - 1 are refused rather than rounded.

Let `/history` refuse whom `/join` refuses, with `401` or `403`: a browser cannot see the status of a refused
WebSocket, so `RoomClient` asks the history, twice, and then stops, with the state `signed-out`. A close with 4403,
as `disconnect` makes it, ends it too (`ended`). `connect()` starts again.

`room.serve(req, { path: "/rooms/", who })` answers all three routes of a page for you
([guide](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/designing-for-hot-actors.md#the-fronts-half)).

In the page, `@wasmkeep/sdk/browser` has `live(url, load)`, which loads again after each change, and `openRoom(url)`,
with the messages and `send`; `@wasmkeep/sdk/react` has them as the hooks `useLive` and `useRoom`
([guide](https://github.com/WasmKeep/wasmkeep/blob/v0.27.0/docs/designing-for-hot-actors.md#the-pages-half)). Both are over
`RoomClient`.

`RoomClient` also sends, if you give it `publish`, the address of your front's route:

```ts
const at = await client.send("hello");   // its position; rejects with a SendError
```

It posts `{"id": "...", "body": "..."}`. Publish the body under that id, and answer the position that
the room gives. (A function in the place of the address serves a front with routes of its own.) Messages go one at a time, in order,
while the room is there. One without an answer goes again under the same id, so the room has it once.
A `SendError` says `not-sent`, or `unknown` where a try had no answer. What waits is lost with the page, and
given up at `close()` and at a sign-out; while the room is away it waits, however long that takes. A `403` refuses
that one message; two `401` in a row sign the page out. **When another user signs in, call `close()` and make a
new client:** what waits would go out as that user.

Deploy the pusher batched. The room records one durable epoch boundary at the
first operation after each cold start, history included, so reconnects learn
losses before the next publish. It keeps 2,000 messages or 8 MiB of UTF-8
bodies. History replies, including framing, stay within 256 KiB. With
`CONFIRM=true` a message is broadcast only once it is durable. `Client.publish`
pokes the pusher only when the room's answer asks for it; `Client.join` always.
