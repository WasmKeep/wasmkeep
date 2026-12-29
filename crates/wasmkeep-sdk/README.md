# wasmkeep-sdk: WasmKeep actors in Rust

Write [WasmKeep](https://github.com/WasmKeep/wasmkeep) actors in Rust. An
actor is a type that implements `Actor` (lifecycle hooks, all optional) and
`http::Guest` (the request handler), exported with `export!`:

```rust
use wasmkeep_sdk::http::{self, IncomingRequest, ResponseOutparam};
use wasmkeep_sdk::{Actor, params, storage};

struct Visits;

impl Actor for Visits {
    // Runs before the first event of each deployed version: create tables here.
    fn on_init() -> Result<(), String> {
        storage::exec("CREATE TABLE IF NOT EXISTS visits (who TEXT NOT NULL)", &[])
            .map(drop)
            .map_err(|e| e.to_string())
    }
}

impl http::Guest for Visits {
    // One request at a time, in arrival order: no locks needed.
    fn handle(_request: IncomingRequest, out: ResponseOutparam) {
        match storage::exec("INSERT INTO visits (who) VALUES (?1)", &params!["someone"]) {
            Ok(_) => http::respond(out, 200, "text/plain", b"recorded\n"),
            Err(e) => http::respond(out, 500, "text/plain", format!("{e}\n").as_bytes()),
        }
    }
}

wasmkeep_sdk::export!(Visits);
```

## Building an actor

The actor is a library crate built for `wasm32-wasip2` with plain cargo; no
other tool is needed.

```bash
cargo new --lib visits && cd visits
cargo add wasmkeep-sdk
```

In its `Cargo.toml`, the library is a `cdylib`:

```toml
[lib]
crate-type = ["cdylib"]
```

With [rustup](https://rustup.rs) and a C linker (`cc`: `build-essential` on Debian and Ubuntu,
`gcc` on Fedora):

```bash
rustup target add wasm32-wasip2
cargo build --release --target wasm32-wasip2
```

The result, `target/wasm32-wasip2/release/<name>.wasm`, is a component for
the `wasmkeep:actor/actor` world; run it with `wasmkeep serve`. The
[tutorial](https://github.com/WasmKeep/wasmkeep/blob/v0.26.0/docs/tutorials/first-actor.md)
goes from an empty directory to an actor whose state survives a restart.

## What is in the crate

- `storage`: the actor's own SQLite database (`exec`, `query`, `params!`).
- `alarms`: one pending alarm per actor, delivered to `Actor::on_alarm`.
- `actors`: calls to other actors of the same app.
- `calls`: several of those calls at once (`calls::call_many`, at most 16,
  one result per call in input order), from actors and fronts
  ([ADR 0025](https://github.com/WasmKeep/wasmkeep/blob/v0.26.0/docs/adr/0025-calling-several-actors-at-once.md)).
- `websockets`: connections to this actor, with the `Actor::on_websocket_*` hooks.
- `env`: configuration and secrets the operator gives the class (or the front).
- `caller`, `Caller`: who sent a request (the app's front, another actor,
  or a client), and the `front` module (below).
- `http`: the request handler, helpers to answer, and outbound requests
  (`http::fetch`, and `http::fetch_all` for several at once).
- `problem`: the structured error envelope an actor may answer a failure with
  (`Problem`, `problem::response`, `problem::classify`), the same bytes the
  TypeScript SDK's typed clients write and read
  (`docs/typed-clients.md` in the repository).
- `client` (feature `client`): typed clients for calls to other actors,
  `contract!` and `record!`; see below.
  It works in a front too.
- `kv`, `queue`, `workflow`: a key-value store, queues and durable workflows,
  each built from actors
  ([KV and queues](https://github.com/WasmKeep/wasmkeep/blob/v0.26.0/docs/kv-and-queues.md),
  [workflows](https://github.com/WasmKeep/wasmkeep/blob/v0.26.0/docs/workflows.md)).
- `db`: a database kept by one actor, like a Cloudflare D1 database: the
  class's handler and migrations, and the client the app's other actors
  use ([below](#a-database-kept-by-one-actor)).
- `blobs`: the actor's or the front's files, in the bucket or on the node's disk (`docs/files.md`
  in the repository).
- `directory`, `broadcast`, `aggregate`, `shard`: a map of ranges to actors, and
  the patterns built on it: rooms past one actor, aggregation trees and
  sharded maps.
- `pg`, `redis`, `mysql`, `nats`: external servers through a connection binding
  the app declares, from actors and fronts, on a pool the node keeps
  ([PostgreSQL](#postgresql), [Redis and Valkey](#redis-and-valkey),
  [MySQL](#mysql), [NATS](#nats)).
- `wasi`: the WASI 0.2 bindings (the `wasip2` crate).

The [API reference](https://github.com/WasmKeep/wasmkeep/blob/v0.26.0/docs/reference/api.md)
lists every host function with its name in each SDK.

## Typed clients

The `client` feature (no dependency) is the Rust side of the TypeScript
SDK's typed clients: declare an actor class's operations once with
`contract!`, and call them with typed inputs and answers. Every input and
answer is checked, and a call returns a value or a `Failure` of nine kinds
(`transport`, `declared`, `problem`, `invalid-details`,
`unsupported-envelope`, `malformed-envelope`, `http`, `invalid-response`,
`invalid-request`), never a panic.

```rust
use wasmkeep_sdk::client::with_query;
use wasmkeep_sdk::{contract, record};

record! { pub struct AddItem { pub sku: String, pub qty: i64 } }
record! { pub struct Count { pub count: i64 } }
record! { pub struct OutOfStock { pub left: i64 } }

contract! {
    pub mod cart {
        fn add_item(AddItem) -> Count
            = POST |i: &AddItem| with_query("/", &[("sku", &i.sku)]),
            errors AddItemError { OutOfStock("cart.out_of_stock"): OutOfStock };
    }
}

let reply = cart::Client::new("cart/alice").add_item(&AddItem { sku: "A1".into(), qty: 2 });
```

`client.batch()` sends several operations at once over `call_many`. See
`docs/typed-clients.md` in the repository for the rules and how Rust differs
from TypeScript.

## Several outbound requests at once

`http::fetch` waits for its answer, and the handler with it. To call
several services, `http::fetch_all` sends a batch at once and waits for
all of it: one result per request, in order, each what `http::fetch`
would give, so one failure does not fail the others.

```rust
use std::time::Duration;
use wasmkeep_sdk::http::{self, FetchRequest};

let urls = ["https://a.example/price", "https://b.example/price"];
let requests: Vec<_> = urls.iter().map(|u| FetchRequest::get(u)).collect();
for result in http::fetch_all(&requests, Duration::from_secs(10), 64 * 1024) {
    match result {
        Ok(r) => { /* r.status, r.body */ }
        Err(e) => { /* why it failed, as text */ }
    }
}
```

The requests are open together, their responses and bodies read as they
come, so the batch takes about as long as its slowest request.
`FetchRequest::new(method, url)` with `.headers(...)` and `.body(...)`
sends more than a GET; bodies are written one after the other. The host
lets an actor have 16 requests open at once: past 16, the rest start as
earlier ones finish.

Headers are ordered pairs whose names compare without case:
`wasmkeep_sdk::headers::Headers` has `get` (the first value), `get_all`
(every value in order), `append`, `set` (replaces all) and `remove`.
`http::request_headers(&request)` and `Fetched::headers` give one, and
`http::respond_headers` sends one, each `Set-Cookie` as its own header.

## A database kept by one actor

`db` makes one actor the owner of an app's shared tables
(the guide is `docs/database.md` in the repository, the design ADR 0029).
The class mounts the handler and lists its schema; deploy it `internal`:

```rust
use wasmkeep_sdk::{db, http};

const MIGRATIONS: &[&str] = &["CREATE TABLE todos (id INTEGER PRIMARY KEY, text TEXT NOT NULL)"];

struct Db;

impl wasmkeep_sdk::Actor for Db {
    fn on_init() -> Result<(), String> {
        db::migrate(MIGRATIONS).map(drop).map_err(|e| e.to_string())
    }
}

impl http::Guest for Db {
    fn handle(request: http::IncomingRequest, out: http::ResponseOutparam) {
        db::handle(request, out); // 403 for anyone but the app's actors and front
    }
}

wasmkeep_sdk::export!(Db);
```

Any other actor of the app sends it SQL, with every value bound:

```rust
use wasmkeep_sdk::db::{self, Statement};
use wasmkeep_sdk::params;

let main = db::Client::new("db/main");
main.exec("INSERT INTO todos (text) VALUES (?1)", &params!["buy milk"])?;   // rows changed, durable
let rows = main.query("SELECT id, text FROM todos ORDER BY id", &[])?;     // columns and values
main.batch(&[                                                               // all kept, or none
    Statement::exec("DELETE FROM todos WHERE id = ?1", &params![1]),
    Statement::query("SELECT COUNT(*) FROM todos", &[]),
])?;
```

**Never pass SQL text from a request to the client**: write it in code
and bind values as parameters. Each request is one transaction (a read is
always rolled back, a write commits durably), statements that control the
transaction are refused, and requests are capped (`db::Limits`). The
TypeScript SDK has the same handler and client, with the same wire
format: either talks to the other
(`examples/db` in the repository).

## PostgreSQL

`pg` reaches an external PostgreSQL through a binding the app declares in
`[connections]` (the guide is `docs/connect-postgres.md` in the
repository, the design ADR 0032). The node holds the URL
and its password; the code names the binding. Actors and fronts alike:

```rust
use wasmkeep_sdk::pg::{self, params};

let rows = pg::query("main", "SELECT id, total FROM orders WHERE customer = $1", &params![customer])?;
let total = rows.get(0, "total").and_then(pg::Value::as_str);     // numeric, as exact text
let n = pg::exec("main", "DELETE FROM carts WHERE customer = $1", &params![customer])?;
pg::batch("main", &[                                                // one transaction: all kept, or none
    pg::exec_stmt("INSERT INTO orders (key, customer) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING",
                  &params![key, customer]),
    pg::query_stmt("SELECT customer FROM orders WHERE key = $1", &params![key]),
])?;
let rows = pg::query_with("main", "SELECT ...", &[], &pg::Options::timeout_ms(500))?;
```

- **Parameters** are `pg::Value`s; `pg::params!` converts Rust values and
  keeps their width (`i32` is `int4`, `i64` is `int8`, `&str` is `text`,
  `Vec<u8>` is `bytea`, `None` is NULL). A type with no case of its own
  travels as text and is cast where the statement says (`$1::inet`);
  `Value::Numeric`, `Uuid`, `Json`, `Date`, `Time`, `Timestamp` and
  `Timestamptz` name the others.
- **Rows** are columns (name and type OID) and values; `rows.get(row,
  "name")` finds the first column of that name, and `as_i64`, `as_f64`,
  `as_bool`, `as_str` and `as_bytes` read a value (`timestamptz` as
  microseconds since the epoch).
- **Errors** (`pg::Error`) say what may have happened:

  | Error | Kept? | Retry |
  | --- | --- | --- |
  | `Sql` (a SQLSTATE: `23505` for a unique violation) | nothing | after fixing the cause |
  | `NotAllowed` (no such binding, class not listed, no URL, a statement that controls the transaction) | nothing was sent | no |
  | `Unavailable` (`pool busy`, `breaker open`, `node busy`, `not held`, the connect failed) | nothing was sent: `is_safe_to_retry()` | yes |
  | `Timeout`, `UnknownOutcome` | may have been: `is_unknown_outcome()` | only a keyed write |
  | `TooLarge` | `batch`: nothing; `query`, `exec`: may have been (`is_unknown_outcome()`) | only a keyed write |

- **Transactions across calls**: `pg::begin("main")?` lends a
  connection to this event; `tx.query`, `tx.exec`, then `tx.commit()`
  (or `tx.rollback()`; dropped, it rolls back). One open per event, and
  no plain `pg::query`, `exec` or `batch` on its binding meanwhile; at
  most the binding's `transaction-timeout-ms` (5 s by default, at most
  10 s), never past the event, after which every call on it is
  `Timeout`; a lost `COMMIT` answer is `UnknownOutcome`; refused on a
  `read-only` binding. A component that calls `pg::begin` imports
  `wasmkeep:connect/postgres-transactions`, deployed once every node
  carries it. The guide's "Transactions across calls" says what holds.

**The host never sends a statement twice**, and an event can run again
(a client's retry, an alarm, a failover), so a write must be safe to run
twice: key it with a unique column and `ON CONFLICT DO NOTHING`, with a
key from the caller's request (never a counter in the actor's database),
and make every statement of a batch keyed. `examples/pg` shows one; the
TypeScript SDK has the same functions in `@wasmkeep/sdk/pg`, and both pass
the same vectors (`src/pg/*-vectors.txt`). A component imports
`wasmkeep:connect` only if it calls these functions.

## Redis and Valkey

`redis` reaches an external Redis or Valkey through a binding of
`kind = "redis"` (the guide is `docs/connect-redis.md` in the repository).
Actors and fronts alike:

```rust
use wasmkeep_sdk::redis;

let set = redis::command("cache", &["SET", "session:42", "token", "NX", "EX", "3600"])?;
let token = redis::command("cache", &["GET", "session:42"])?.as_str().map(str::to_owned);
let replies = redis::pipeline("cache", &[&["INCR", "a"][..], &["GET", "b"]])?;  // one round trip
let block = redis::atomic("cache", &[&["INCR", "n"][..], &["EXPIRE", "n", "60"]])?; // MULTI ... EXEC
```

A reply is a `redis::Value` tree (`Nil`, `Status`, `Integer`, `Bulk`,
`Array`, an `Error` inside an array; `as_str`, `as_i64`, `as_array`).
`pipeline` and `atomic` answer one `Result` per command. Blocking
commands, the subscribe family, `SELECT`, `MULTI` and the others that
would change a pooled connection are refused before anything is sent
(`Error::NotAllowed`). Errors say what may have happened as `pg`'s do
(`is_safe_to_retry()`, `is_unknown_outcome()`). A plain command that returns
`Error::Server` did not run. Only `EVAL`, `EVALSHA`, `EVAL_RO`, `EVALSHA_RO`,
`FCALL` and `FCALL_RO` return `Error::ScriptServer` for a server error.
Its kind is still `server`, but the outcome is unknown because a script
or function can write before returning an error. `TooLarge` means the commands ran
and only their replies are lost. Key every write (`SET ... NX`, or a
script that checks and writes in one step; `examples/redis` shows one).
A component imports `wasmkeep:connect/redis` only if it calls these
functions, and is deployed only once every node carries it.

## MySQL

`mysql` reaches an external MySQL or MariaDB through a binding of
`kind = "mysql"` (the guide is `docs/connect-mysql.md` in the repository).
The shape of `pg`, with `?` parameters:

```rust
use wasmkeep_sdk::mysql::{self, params};

let rows = mysql::query("main", "SELECT id, total FROM orders WHERE customer = ?", &params![customer])?;
let placed = mysql::exec(
    "main",
    "INSERT IGNORE INTO orders (idempotency_key, customer) VALUES (?, ?)",
    &params![key, customer],
)?;
// placed.rows: rows matched; placed.last_insert_id: the AUTO_INCREMENT value, if one was generated
```

Values: `Int64` and `Uint64` (every integer, `YEAR` unsigned), `Float32`,
`Float64`, `Decimal` (exact text), `Text`, `Bytes` (binary strings, `BIT`,
spatial), `Json`, `Date`, `Time` (a duration), `Datetime` (`DATETIME` and
`TIMESTAMP`, ISO 8601 in UTC). `Error::Sql` carries the MySQL error
number (`code()`) and the SQLSTATE; the other errors say what may have
happened as `pg`'s do. A `batch` is one transaction, and refuses the
statements MySQL commits on its own (`CREATE`, `ALTER`, `DROP`, ...).
`examples/mysql` keys its writes with `INSERT IGNORE`. A component imports
`wasmkeep:connect/mysql` only if it calls these functions, and is
deployed only once every node carries it.

## NATS

`nats` reaches an external NATS server or cluster through a binding of
`kind = "nats"` (the guide is `docs/connect-nats.md` in the repository):
publish, and request with one reply. No subscribe.

```rust
use wasmkeep_sdk::nats;

nats::publish("events", "orders.created", br#"{"id":42}"#)?; // the server has it
let ack = nats::publish_to_stream(
    "events",
    "orders.created",
    &[nats::header("Nats-Msg-Id", &key)],
    br#"{"id":42}"#,
)?; // ack.stream, ack.sequence, ack.duplicate
let reply = nats::request("events", "pricing.quote", b"sku-1")?;
```

`publish` returns once the server has the message (a `PING` answered),
which says nothing of a JetStream stream; `publish_to_stream` waits for
the stream's acknowledgement. Errors: `Server` (a permissions refusal),
`NoResponders` (a bare 503), `Jetstream` (the stream
refused it, with its codes), and the connector errors `pg`'s have, with
`is_safe_to_retry` and `is_unknown_outcome`. Retry `NoResponders` only if
your services never send a bare 503 themselves. Key a publish that may be
retried with a `Nats-Msg-Id` header (`examples/nats` does). A component
imports `wasmkeep:connect/nats` only if it calls these functions, and is
deployed only once every node carries it.

## Writing a front

A front is an app's stateless `wasi:http` component
([ADR 0023](https://github.com/WasmKeep/wasmkeep/blob/v0.26.0/docs/adr/0023-the-front.md)):
it receives every request outside `/actor/` and `/_wasmkeep/`, routes,
signs users in, and calls the app's actors with `actors::call` as an
inside caller, so it reaches `internal` classes. It targets the
`wasmkeep:actor/front` world, which has `actors` and `env` and none of
the actor world's storage, alarms or WebSockets, so its crate depends on
the SDK without the default `actor` feature:

```bash
cargo add wasmkeep-sdk --no-default-features
```

With the feature on, the component also imports the actor world and is
not a front. Cargo unifies features of crates built together, so build a
front in its own workspace (or with `-p`), as the examples do.

```rust
use wasmkeep_sdk::front::{self, actors};
use wasmkeep_sdk::http::{self, IncomingRequest, ResponseOutparam};

struct Front;

impl http::Guest for Front {
    fn handle(_request: IncomingRequest, out: ResponseOutparam) {
        let call = actors::Request {
            method: "GET".into(),
            path: "/".into(),
            headers: vec![],
            body: vec![],
        };
        match actors::call("todos/alice", &call) {
            Ok(response) => http::respond_with(out, &response),
            Err(e) => http::respond_with(out, &front::unavailable(&e)),
        }
    }
}

wasmkeep_sdk::export_front!(Front);
```

The clients of the patterns need no feature: `kv`, `queue`, `workflow`, `db`,
`directory`, `shard`, `room` and `aggregate` reach the actors that keep the data.
What serves them needs `actor`. The `front` module has:

- `actors`, `env`: the same modules as in an actor. The callee reads
  `<tenant>/_front/main` as its caller; `env::get` reads the front's own
  values (`serve --front-env FILE`).
- `caller(&request)`: `Caller::Front`, `Caller::Actor(address)` or
  `Caller::Outside`, from the `x-wasmkeep-caller` header the host sets. A
  client cannot set it: the host removes it from what clients send, and
  from what guests send on `actors.call`. Only the exact value
  `<tenant>/_front/main` is the front, and any value the host never sends
  is `Outside`. Actors use it to answer their front only:
  `if wasmkeep_sdk::caller(&request) != Caller::Front { /* 403 */ }`,
  which keeps a sensitive class closed if it is ever deployed `open`.
- `host(&request)`: the request's authority, the client's `Host` (behind a
  proxy, only if the proxy passes it). The client chooses it, unvalidated:
  escape it where it goes (HTML, JSON).
- `scheme(&request)`: `"https"` when the first `X-Forwarded-Proto` value is
  `https`, else `"http"`. A client can send that header too, so it is only
  as good as the proxy in front of the node, which must replace it: use it
  for links and redirects, never to decide what a request may do.
- `unavailable(&err)`: the answer for a failed call: `503` with
  `Retry-After: 1` for `failed` and `timeout`, `500` for the others, with
  a generic body (log the error's detail; do not send it to the client).
- `is_websocket(&request)` and `hand_off(class, name, path)`: sockets
  through the front (ADR 0027, `docs/adr/0027-sockets-through-the-front.md`).
  `is_websocket` is true when the host marked the request as
  a client's WebSocket upgrade (`x-wasmkeep-upgrade`, which a client
  cannot send). Answering `hand_off("room", name, "/ws?user=alice")` to
  it stops the front's instance and has the host open the socket on
  `room/<name>` as an inside caller, so the class can be `internal`; the
  room's `on-websocket-open` receives the path. Check the client's token
  and the name first: an `internal` room trusts what the path says, and
  only an `internal` room knows every socket came through the front. If
  the room refuses, the client gets a 403 with the room's error. The
  host strips the `x-wasmkeep-` range from every outbound HTTP answer,
  so an upstream's answer passed on cannot hand a socket
  off.
- `is_channel_handshake(&request)`, `accept_channels(&request, paths,
  keep)` and `is_channel(&request)`: channels, several actors over one
  WebSocket (ADR 0050). `accept_channels` accepts a client's
  channel socket: its channels may name `paths` (exact, or a prefix ending
  in `/*`), and each shows the front again the handshake headers named in
  `keep`. It authorises no actor: each channel then reaches the front as
  a request `is_channel` is true for, and the front hands it off with
  `hand_off` where it means to (`is_websocket` is false for it). Check the
  session and `Origin` at the handshake, and a kept cookie again at each
  channel.
- `export_front!(Type)`: exports the request handler, and nothing else.

Validate any name you take from a request before using it in an address:
each new name is a new actor with its own database.
[`examples/todo-front`](https://github.com/WasmKeep/wasmkeep/tree/v0.26.0/examples/todo-front)
is a front with a page, a JSON API, sign-in by token, and an `internal`
class that checks `caller()`.

Without the `actor` feature the crate has `front`, `actors`, `env`,
`caller`, `http` and `wasi`; `storage`, `alarms`, `websockets`, `Actor`,
`export!`, `params!`, `db`, `kv`, `queue` and `workflow` need it.

## Tests in which a node dies

With the feature `test-kit`, `test_kit` runs your project on a real node, in `cargo test`, and
kills the node before or after a save of an actor that you name: `TestApp::start`, `node_dies`,
`send_until_answered`, and `every_death`, which tries each. See
[test what a death leaves](https://github.com/WasmKeep/wasmkeep/blob/v0.26.0/docs/build/testing.md).

## Versions

The crate has the version of the WasmKeep server it is released with: use
the two at the same version (`cargo add wasmkeep-sdk@VERSION`, with the
number `wasmkeep --version` prints). It needs Rust 1.97 or later. The
interface it binds to, `wasmkeep:actor@0.2.0`, is versioned on its own: the
WIT files are in `wit/`, a copy of the ones the server is built from.

## License

Apache-2.0; see `LICENSE` and `NOTICE`. WasmKeep is alpha.

## Directory (ADR 0040, R1)

`directory::Directory` is library code exported by an app's own internal
class; custom classes can delegate to `directory::handler::{init, handle}`.
Each actor holds one map. `directory::Client` provides `create`, `lookup`,
`entries`, `change` (`Change::Split` or `Change::Merge`), and `delete`.
`directory::point` hashes key bytes with FNV-1a followed by fmix64.

The creator owns mutations; inside callers may read. Bounds are `u64`,
with `Entry::hi = None` for 2^64. Versions are positive SQLite integers;
conflicts return the current map version. Maps hold at most 4,096 ranges
and metadata is at most 1 KiB per range. Targets and nonempty operation ids
are capped at 1 KiB of UTF-8 each. A change commits once, durably; retry an
unknown outcome with the same op id **before submitting another change**.
Only the latest operation's result is retained. A map lookup is one actor
event and sees either side of a change, never a partial change.

Broadcast groups and rooms are in `broadcast` (below), not in this module.

### Room core (ADR 0040, R2)

`broadcast::Room` is an internal room actor; `broadcast::Client` is available
also without the `actor` feature for a stateless HTTP front. The front
handles authorization and maps its publish and `GET /history?after=e.n`
requests to the client's `publish` and `history` methods. The internal
`/wasmkeep-room/v1/` protocol uses the SDK's binary framing; positions retain
all 63 SQLite integer bits. History returns `lost`, `reset`, `more`, the head,
and messages with their individual positions. Continue a paginated read from
the last returned message's position. For a browser, `Client::history_json`
answers the page as the browser's JSON, rendered by the room in SQLite (the
same bytes as the TypeScript front's `JSON.stringify(historyJSON(...))`),
for the front to return unread: at most 256 messages and about 64 KiB of
bodies, at least one message, `more` when cut.

Deploy the room with batched writes. The first operation after each cold
start, including history, records one durable epoch boundary so a reconnect
can learn of a loss before another publish. Publishes use plain writes and
set no alarm. The window holds 2,000 messages or 8 MiB of UTF-8 bodies;
history replies include framing within their 256 KiB bound. For
confirmation, delegate initialization to `broadcast::handler::init(true)`:
the room's pull then flushes first, and the pusher retries 50 ms later while
uploading.

Delivery is a fifth class since 0.7.0 (ADR 0040, section 13), deployed
internally as `pusher`: delegate its `on_alarm` to
`broadcast::pusher::handler::scaling(&mut scaling, &mut round)` (or
`::round` for fixed edges) and its `handle` to
`broadcast::pusher::handler::handle` (the poke). It pulls from
`room/<its name>` (`pusher::handler::room_class` changes the class).
`Client::publish` pokes the pusher only when the room's answer asks for it.
A room deployed with 0.6.0 moves its group to its pusher by itself (see the
changelog).
