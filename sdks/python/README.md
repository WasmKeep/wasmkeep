# WasmKeep actors in Python

Write [WasmKeep](https://github.com/WasmKeep/wasmkeep) actors as plain Python
classes. WasmKeep is a self-hosted platform for actors: WebAssembly
components, each with its own SQLite database, handling one event at a time.
This package is the SDK and the command that builds your module into such a
component, with
[componentize-py](https://github.com/bytecodealliance/componentize-py)
(CPython embedded). WasmKeep is alpha.

## Install

```bash
python3 -m venv .venv && . .venv/bin/activate   # Debian, Ubuntu: sudo apt install python3-venv
pip install wasmkeep
```

That is all a build needs: the package carries the WIT files of the
`wasmkeep:actor` world, and componentize-py comes with it at the version
the SDK is written for. To run the result you need the `wasmkeep` server:
[install a release](https://github.com/WasmKeep/wasmkeep#install) of the
same version as the package.

## A first actor

`app.py`:

```python
from wasmkeep import Actor, storage


class Hits(Actor):
    # Once per deployed version, before any other event: create tables here.
    def init(self):
        storage.exec("CREATE TABLE IF NOT EXISTS hits (at INTEGER NOT NULL)")

    # One HTTP request at a time, in arrival order: no locks needed.
    def fetch(self, req):
        storage.exec("INSERT INTO hits (at) VALUES (unixepoch())")
        [row] = storage.query("SELECT count(*) AS n FROM hits")
        return {"hits": row["n"], "path": req.path}   # a dict is sent as JSON


WitWorld, IncomingHandler = Hits.exports()
```

Build it into a component and serve it:

```bash
python -m wasmkeep build app -o actor.wasm
wasmkeep serve --actor hits=actor.wasm
```

In another terminal:

```bash
curl localhost:8080/actor/hits/alice   # {"hits": 1, "path": "/"}
curl localhost:8080/actor/hits/alice   # {"hits": 2, "path": "/"}
curl localhost:8080/actor/hits/bob     # {"hits": 1, "path": "/"}: another actor, its own database
```

`build` takes the module's name (`app` for `app.py`), found in the current
directory; `-p DIR` (repeatable) names other directories to find it and
what it imports in. Pure-Python packages installed in the same environment
are bundled too. The last line of `app.py` is what the component exports:
keep it at module level.

The code at the top of your modules runs once, at the build, and every actor and request starts from
what it left. **Make ids, tokens, times and a `random.Random()` of your own in a handler:** made at the
top, they are the same everywhere. For a secret use `secrets`.

The other hooks, all optional:

```python
from wasmkeep import Actor, sockets


class Room(Actor):
    # The alarm set with alarms.set(...) fired (at least once).
    def alarm(self):
        pass

    def websocket_open(self, conn, path):
        sockets.send(conn, "welcome")       # return False to refuse

    def websocket_message(self, conn, data):
        sockets.broadcast(data)

    def websocket_close(self, conn, code, reason):
        pass
```

## Versions

| | |
| --- | --- |
| The package | The version of the WasmKeep server it is released with; use the two at the same version |
| componentize-py | 0.25.1 exactly, installed with the package: the SDK imports the bindings that version generates |
| Python, to run the build | 3.10 or later (CI builds with 3.13) |
| Python, in the component | CPython 3.14, the one componentize-py 0.25.1 embeds, whatever Python ran the build |
| The interface | `wasmkeep:actor@0.2.0`, versioned on its own: `wasmkeep.WIT_VERSION`, the WIT files in the package's `wit/` |

`python -m wasmkeep --version` prints the package's version and the
interface's.

## Outside a component

The host's functions (`storage`, `alarms`, `actors`, `sockets`, `env`,
`http`, and `exports()`) exist only inside a built component, running on a WasmKeep
node. Under plain CPython the package imports, so an editor resolves it and
the build command runs, but calling one of them raises `RuntimeError`: an
actor is tried by building it and serving it (`wasmkeep serve` runs on a
laptop). Keep logic you want to unit-test in functions that take and return
plain values.

## API

| | |
| --- | --- |
| `storage.exec(sql, *params)` | Runs a statement; returns the rows changed |
| `storage.exec_durable(sql, *params)` | The same, returning once the write is durable (inside a transaction, only `COMMIT`). In a class with `gated` writes it returns once committed on this node, and what leaves the actor waits for the bucket ([what saved means](../../docs/what-saved-means.md#opt-in-to-gated-writes)) |
| `storage.query(sql, *params)` | Rows as dicts, by column name |
| `storage.delete_self()` | Deletes this actor when the event ends |
| `storage.delete_self_durable()` | Deletes this actor now; returns once the delete is durable (raises `SqlError`) |
| `wasmkeep.blobs` (imported by name) | [Files](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/files.md): `put` (`content_type=`, `if_absent=`, `if_match=`), `get`, `head`, `delete`, `list`, `list_all`, `open_read`, `open_write`, `link_download`, `link_upload`; they raise `BlobError` (`kind`, `detail`) |
| `wasmkeep.pg`, `wasmkeep.pg_transactions` (imported by name) | [PostgreSQL](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/connect-postgres.md) through a connection of the app: `query`, `exec`, `batch`; `begin` (a `Transaction`, also a `with` block). They raise `PgError` (`kind`, `sqlstate`, `unknown_outcome`, `safe_to_retry`) |
| `wasmkeep.mysql` (imported by name) | [MySQL and MariaDB](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/connect-mysql.md), the same way: `query`, `exec` (a `Changed`, with the `AUTO_INCREMENT` value), `batch`; `MysqlError` has `code` |
| `wasmkeep.redis` (imported by name) | [Redis and Valkey](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/connect-redis.md), the same way: `command`, `pipeline`, `atomic`, `text`; they raise `RedisError` |
| `wasmkeep.nats` (imported by name) | [NATS](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/connect-nats.md), the same way: `publish`, `publish_to_stream`, `request`; they raise `NatsError` |
| `storage.flush()` | Returns once everything committed so far is durable (raises `SqlError`) |
| `alarms.set(at_ms)`, `alarms.get()`, `alarms.clear()` | The actor's single alarm, in ms since the Unix epoch |
| `env.get(name, default=None)` | The class's configuration value or secret (`deploy --config`, `secrets set`, `serve --env`; last wins; see [`env`](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/reference/api.md#interface-env)), or `default` |
| `actors.self_address()` | This actor's `ActorAddress` (`tenant`, `class_name`, `name`) |
| `caller(req)` | Who sent the request, a `Caller`: `kind` is `"front"` (the app's front), `"actor"` (another actor: `address`) or `"outside"` (a client). A client cannot forge it: `if caller(req).kind != "front": return Response("forbidden\n", 403)` |
| `host(req)`, `scheme(req)`, `unavailable(error)` | The request's authority, or `None`; `"https"` or `"http"`; and the answer to a call that failed: 503 with `Retry-After: 1` when trying again may work, else 500. A client chooses the first two: never decide by them what a request may do |
| `actors.call("class/name", method=, path=, headers=, body=)` | Calls another actor; returns a `CallResponse` (`status`, `headers`, `body`, `text()`, `json()`) |
| `actors.call_many([(address, {...}), ...])` | Several calls at once, at most 16, each with the other arguments of `call`: a `CallResponse` or a `CallError` for each, in order |
| `sockets.send(conn, data)`, `try_send(conn, data)` (`"ok"`, `"gone"` or `"backpressure"`), `broadcast(data, except_conn=)`, `close(conn, code, reason)`, `connections()` | The actor's WebSockets (str is text, bytes binary) |
| `http.fetch(url, method=, headers=, body=, timeout_ms=, limit=)`, `http.fetch_all(requests)` | Outbound HTTP, one request or several at once ([below](#outbound-http)) |
| `Response(body, status, headers)`, `json(value, status)` | Full responses; a handler may also return str, bytes, a dict or a list |
| `req.bytes(limit)`, `req.text(limit)` | The request's body. With a `limit`, `None` when it is longer: at most `limit + 1` bytes are read, whatever its length says |
| `Headers`, `req.fields`, `CallResponse.fields` | Ordered header pairs, names compared without case: `get(name)` is the first value, `get_all(name)` every value in order, `append`, `set` (replaces all), `delete`. `req.header_list` and `CallResponse.header_list` are the raw pairs; a `Response` may take `header_list=[("set-cookie", "a=1"), ("set-cookie", "b=2")]`, and `actors.call` takes `headers=` as a dict (list values repeat), pairs or `Headers`. `Set-Cookie` is never joined. The older `headers` dicts hold the first value of each name, and are deprecated |

SQL values are `None`, `int`, `float`, `str` and `bytes` (`bool` binds as 0
or 1). Failures raise `SqlError` (with `.kind`: syntax, constraint, bind, ...)
and `CallError` (`.kind`: invalid-address, reentrant, too-large, timeout,
failed). An exception in `fetch` becomes a 500; in `init` or `alarm` it fails
the event (an alarm is retried).

One instance of your class handles events until the actor hibernates; keep
anything that must survive in `storage`, not on `self`.

## Outbound HTTP

`http.fetch` sends one request and waits for its response; `http.fetch_all`
sends several at once and waits for all of them. Both behave as the Rust,
TypeScript and Go SDKs' helpers do (`http::fetch` and `http::fetch_all`,
`http.fetch` and `http.fetchAll`, `Fetch` and `FetchAll`), and pass the same
shared tests.

```python
from wasmkeep import Actor, http


class Prices(Actor):
    def fetch(self, req):
        r = http.fetch("https://api.example.com/price", timeout_ms=2000)
        if r.status != 200:
            return {"error": r.status}
        return {"price": r.json()["price"]}
```

| | |
| --- | --- |
| `url` | `http://` or `https://` |
| `method` | `GET` unless given |
| `headers` | A dict (a list value sends one header per value), pairs in order, or a `Headers` |
| `body` | bytes, or a str sent as UTF-8; sent with its `content-length` |
| `timeout_ms` | Bounds connecting, the first byte of the response and each gap between bytes; 10 s unless given, and for 0 |
| `limit` | Bytes of the response body kept (the rest is dropped unread, and that is not an error); 16 MiB unless given, and for 0 |

The response, a `Fetched`, has `status`, `headers` (by name, the first value
of a repeated one; deprecated), `header_list` (every header in the order received),
`fields` (a `Headers`), `body`, `text()` and `json()`. A status is never an
error, 404 and 500 included. `http.FetchError` is raised when there is no
response (refused, timed out, an unsupported scheme, the host's egress
rules) and when the body breaks before its end (a reset, a close short of
its `Content-Length`, a timeout between bytes): its message then says
`incomplete body`, and the bytes that came are not returned as an answer.

```python
batch = http.fetch_all([
    http.FetchRequest("https://a.example/x"),
    http.FetchRequest("https://b.example/y", method="POST", body=b"..."),
])
for result in batch:          # one per request, in order
    if result.ok:
        print(result.response.status)
    else:
        print(result.error)   # a FetchError; the others still answered
```

The batch's requests are open together, their responses and bodies read as
they come, so it takes about as long as its slowest request rather than the
sum. The host lets an actor have 16 requests open at once: past 16, the rest
start as earlier ones finish. A handler is synchronous, so `fetch_all` is
the way to overlap requests; threads would not help.

The actor's event waits meanwhile (other events to it queue); waiting does
not count against its CPU budget, but does against the event's wall-clock
limit (30 s by default). The host's egress rules apply: public addresses
only unless the operator allows more, and not the ports browsers block.

## Key-value and queues

`wasmkeep.kv` and `wasmkeep.queue` are clients for key-value shards and
queues built from actors ([ADR 0015](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/adr/0015-kv-and-queues-as-sdk-patterns.md)).
The shard and queue classes are the Rust SDK's: deploy the components of
[`examples/jobs`](https://github.com/WasmKeep/wasmkeep/tree/v0.31.0/examples/jobs)
as classes `kv` and `queue` (a release carries them already built, `kv.wasm`
and `queue.wasm`). These clients speak their protocol over `actors.call`, byte for byte like the
Rust and TypeScript clients, so all of them share the same data.

```python
from wasmkeep import Actor, kv, queue

store = kv.Client("kv", 8).with_read_cache(60_000)   # 8 shards; get may serve 60 s old reads
jobs = queue.Client("queue/jobs")


class App(Actor):
    def fetch(self, req):
        if queue.is_delivery(req):                    # a push from a queue
            return queue.handle_delivery(req, lambda _queue, m: "ack")
        version = store.put("user:42", "Ada")
        store.compare_and_set("user:42", version, "Ada L.")   # KvError "conflict" if it moved
        jobs.send("resize 42")
        return store.get("user:42").value


WitWorld, IncomingHandler = App.exports()
```

| | |
| --- | --- |
| `kv.Client(class_name, shards)` | Keys over `shards` actors `class_name/shard-<i>`; every caller uses the same count |
| `get(key)`, `get_fresh(key)` | An `Entry` (`value`, `version`, `expires_at`) or `None`; `get_fresh` skips the read cache |
| `put(key, value)`, `put_with(key, value, expect=, ttl_ms=, durable=)` | The new version; `expect` is `"any"`, `"absent"` or a version |
| `compare_and_set(key, expected, value)` | `put` only at version `expected` (`None`: absent) |
| `delete(key)`, `delete_if(key, version)` | `True` if the key was there |
| `list(prefix, after=None, limit=100)` | Keys (`bytes`) from every shard, in byte order |
| `queue.Client(address)` | One queue actor, `class/name` |
| `send(body)`, `send_delayed(body, ms)`, `send_batch(bodies)` | Ids, once durable; a batch (up to 1,000) is all or none |
| `lease(max, visibility_ms)`, `ack(m)`, `retry(m, delay_ms=None)`, `settle(items)` | Pull consumers; `ack` and `retry` are `False` for a stale lease |
| `stats()`, `dead_letters(limit)` | `Stats` (`ready`, `delayed`, `in_flight`, `dead`) and `DeadLetter`s |
| `dead_letters_after(failed_at, id, limit)`, `delete_dead_letters(ids)` | The dead letters after that one (`0, 0` begins), and one flag per id |
| `queue.is_delivery(req)`, `queue.handle_delivery(req, handle)` | Push consumers: `handle(queue, message)` returns `"ack"`, `"retry"` or `queue.RetryAfter(ms)` |

Failures raise `kv.KvError` (`.kind`: conflict, key-too-long, storage, call,
refused with `.status`) and `queue.QueueError` (storage, call, refused);
numbers outside Rust's `u32`/`u64` raise `ValueError`. The
[guide](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/kv-and-queues.md#python) covers the semantics and
limits; [`examples/py-jobs`](https://github.com/WasmKeep/wasmkeep/tree/v0.31.0/examples/py-jobs) is a working app.

## A database kept by one actor

`wasmkeep.db` sends SQL to an actor that keeps an app's shared tables. That
class is `db.wasm` of a release, or one written in Rust or TypeScript
([guide](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/database.md)); only the client is in Python.

```python
from wasmkeep import db

main = db.Client("db/main", migrations=["CREATE TABLE todos (id INTEGER PRIMARY KEY, text TEXT NOT NULL)"])
main.exec("INSERT INTO todos (text) VALUES (?1)", ["buy milk"])     # rows changed
main.query("SELECT id, text FROM todos").objects()                  # [{"id": 1, "text": "buy milk"}]
main.batch([db.exec_stmt("DELETE FROM todos"), db.query_stmt("SELECT 1")])  # all kept, or none
```

`read` runs several reads on the same data. A failure raises `db.DbError`
(`.kind`: sql, not-allowed, too-large, call, refused; after "call" a write may
have been kept). Bind every value as a parameter; never pass SQL from a request.

## Aggregation trees and sharded maps

The callers of the scaling patterns (ADR 0047, ADR 0049). The
classes are a release's components or Rust (maps), Rust or TypeScript (trees); these speak their frozen `v1` wire,
and their tests read the shared vectors in
[`conformance/patterns`](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/conformance/patterns/README.md)
([guide](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/kv-and-queues.md#python)).

| Module | |
| --- | --- |
| `directory` | `point(key)`; `Client(address)`: `lookup`, `entries`; `Map.lookup` |
| `aggregate` | `Client(tree, route=)`: `add`, `add_durable`, `read`, `list`, `setup`, `stats`; routes `Leaves(n)`, `Snapshot(map)`, `Directory()`. An add the leaf never ran (its queue full, `429`, or `503` without `x-wasmkeep-outcome: unknown`) goes to the next leaf once; nothing else is resent |
| `kv` | `MapClient(class, map, route=, retry_for_ms=)`: `get`, `put`, `put_with`, `compare_and_set`, `delete`, `delete_if`, `list`. A shard's refusal is followed (the hint once, then the map) for `retry_for_ms`, then `KvError` "closed"; a failed call is never resent |
| `shard` | `Admin(class, map)`: `setup`, `split`, `merge`, `move_boundary`, `summary`, `source`, `sizes`, `status`, `cancel`; `Operator(class, map)`: `check`, `repair`, `clear_aside`; routes `Shape(n)`, `Snapshot(map)`, `Directory()` |
| `room` | `Client(address)`: `publish`, `history`, `history_json`: the client of a [big room](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/designing-for-hot-actors.md#use-the-reconnecting-room-for-one-ordered-stream) |

See [`examples/py-sharded-kv`](https://github.com/WasmKeep/wasmkeep/tree/v0.31.0/examples/py-sharded-kv).

## Workflows

Use `wasmkeep.steps` to write [named steps](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/named-steps.md).
Call `steps.init_handler()` in `init` and `steps.handle` in `fetch`.

`wasmkeep.workflow` starts and follows durable workflows
([ADR 0019](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/adr/0019-workflows-as-an-sdk-pattern.md)): the
workflow class is written with the Rust SDK's runner (as
[`examples/workflows/orders`](https://github.com/WasmKeep/wasmkeep/tree/v0.31.0/examples/workflows/orders),
which a release carries already built, `workflows-orders.wasm`), one actor
per instance, and this client speaks its protocol over `actors.call`, like
the Rust `workflow::Client`.

```python
from wasmkeep import workflow

orders = workflow.Client("orders")              # instance `id` is actor `orders/<id>`
orders.start("order-42", "item=book")           # a Status; idempotent while kept
orders.send_event("order-42", "approved", b"")
status = orders.status("order-42")              # status.state, .output, .error, ...
orders.cancel("order-42")
```

| | |
| --- | --- |
| `workflow.Client(cls)` | Instances of the workflow class `cls` |
| `start(id, input=b"")` | Records the start (the instance runs in its own event, right after); returns its `Status` |
| `status(id)`, `cancel(id)` | The instance's `Status`; `cancel` stops it (a finished one is unchanged) |
| `send_event(id, name, payload=b"")` | Delivers an event, recorded durably |
| `Status` | `state` (`"running"`, `"waiting"`, `"completed"`, `"failed"`, `"cancelled"`), `wake_at`, `waiting_for`, `output`, `error`, `positions`, `is_finished` |

Failures raise `workflow.WorkflowError` (`.kind`: unknown, finished, call,
refused with `.status`). The [guide](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/workflows.md#python) covers
the semantics.

## Writing a front

A front is an app's stateless component
([ADR 0023](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/adr/0023-the-front.md)):
it gets every request outside `/actor/` and `/_wasmkeep/`, routes, signs users in,
and calls the app's actors as an inside caller, so their classes can be `internal`.
Subclass `Front` in the place of `Actor`, and export one name:

```python
from wasmkeep import CallError, Front, Response, actors, hand_off, is_websocket, unavailable

class App(Front):
    def fetch(self, req):
        user = signed_in(req)  # your own check
        if user is None:
            return Response("sign in\n", 401)
        if is_websocket(req):
            return hand_off("room", "lobby", f"/ws?user={user}")
        try:
            return actors.call(f"todos/{user}", path="/").text()
        except CallError as e:
            return unavailable(e)

IncomingHandler = App.exports()
```

```bash
python -m wasmkeep build app --world front -o front.wasm
wasmkeep serve front.wasm --actor todos=todos.wasm --front-env front.env
```

| Function | |
| --- | --- |
| `is_websocket(req)`, `hand_off(class_name, name, path)` | A client's WebSocket upgrade, and the answer that opens it on an actor. Check the client and the name first: an `internal` class trusts the path |
| `is_channel_handshake(req)`, `accept_channels(req, paths, keep)` | A channel socket, which carries several actors, and the answer that accepts it |
| `is_channel(req)` | One channel of it, to `hand_off` or refuse. `is_websocket` is False for it |
| `room.serve(req, path, who, message, origins)` | Answers a page's three requests to a room (`@wasmkeep/sdk/browser`): you say who may do what ([guide](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/designing-for-hot-actors.md#the-fronts-half)) |
| `room.Client(address).join(directory, client, after)` | The answer that hands a client to the edge of a big room that has it |

A front also has `env`, `http`, `caller`, `host`, `scheme`, and the clients: `kv`,
`queue`, `workflow`, `room`, `aggregate`, `directory`, and the database and broker
modules. Each request gets a new instance, so it has no `storage`, `alarms` or
`sockets`: using one raises an error that says so. CPython starts for each request
too: [which language to take for a front](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/languages.md#which-language-for-a-front).
[`examples/py-todo-front`](https://github.com/WasmKeep/wasmkeep/tree/v0.31.0/examples/py-todo-front)
is a whole one.

## Tests in which a node dies

`wasmkeep.test_kit` runs your project on a real node, in unittest, pytest or another, and kills
the node before or after a save of an actor that you name: `TestApp`, `node_dies`,
`send_until_answered`, and `every_death`, which tries each. It is for your machine, not for a
component. See [test what a death leaves](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/build/testing.md).

## From a clone

The [examples](https://github.com/WasmKeep/wasmkeep/tree/v0.31.0/examples) build
against the SDK in the repository, with the same command
(`examples/py-counter/build.sh`): [counter](https://github.com/WasmKeep/wasmkeep/tree/v0.31.0/examples/py-counter),
[chat room](https://github.com/WasmKeep/wasmkeep/tree/v0.31.0/examples/py-chat-room),
[jobs](https://github.com/WasmKeep/wasmkeep/tree/v0.31.0/examples/py-jobs)
(key-value, queues and workflow orders). The protocol code
(`wasmkeep/wire.py`) imports no host bindings, so the SDK's unit tests run
under plain CPython, without componentize-py:

```bash
sdks/python/test/run.sh          # python3 -m unittest discover -s test
```

Python components are large (about 19 MB, CPython included) and slower than
Rust: see [languages](https://github.com/WasmKeep/wasmkeep/blob/v0.31.0/docs/languages.md).

## License

Apache-2.0; see `LICENSE` and `NOTICE` in the package.
