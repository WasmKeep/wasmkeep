# A database kept by one actor

Every actor has its own SQLite database. For tables several actors
share (users, orders, a catalogue), the SDKs have a
**database pattern**: one actor owns the tables, like a Cloudflare D1
database, and the app's other actors and its front send it SQL with a
client over `actors.call`. From 0.21 the class that owns the tables comes ready with a
release, `db.wasm`; its clients are in Rust, TypeScript and [Python, Go, C and
Zig](#python-go-c-and-zig). It gets what every actor gets (replication,
failover, the access rules) and has the same limits. Why, and the exact
wire format, are in [ADR 0029](adr/0029-a-database-client-as-an-sdk-pattern.md).
A working app: [`examples/db`](../examples/db) (Rust) and
[`examples/ts-db`](../examples/ts-db) (TypeScript).

> **SQL comes from your code, never from a client.** The database runs
> whatever SQL its callers send. Only the app's own actors and its front
> can call it (outside requests get `403`), so that is safe as long as
> you never pass SQL text from a request, a message or any other input
> to the client, and bind every value as a parameter (`?1`) instead of
> formatting it into the SQL.

## The database class

Name `db.wasm` of a [release](https://github.com/WasmKeep/wasmkeep/releases) (in its
`wasmkeep-components-<version>.tar.gz`) in the app's
[`wasmkeep.toml`](project-file.md), beside your own class:

```toml
[classes.db]
component = "db.wasm"
access = "internal"

[classes.app]
component = "app.wasm"
access = "open"
```

Each actor of the class is one database: `db/main`, or `db/eu` and `db/us`, or one per tenant. Outside
requests never even create an actor. The class has no code of yours, so **your client brings the schema:**

```ts
import { db } from "@wasmkeep/sdk";

const main = new db.Client("db/main", {
  migrations: [
    "CREATE TABLE todos (id INTEGER PRIMARY KEY, text TEXT NOT NULL, done INTEGER NOT NULL DEFAULT 0)",
    "CREATE INDEX todos_done ON todos (done)",
  ],
});
main.exec("INSERT INTO todos (text) VALUES (?1)", ["buy milk"]);
```

```rust
let main = db::Client::new("db/main").migrations(&[
    "CREATE TABLE todos (id INTEGER PRIMARY KEY, text TEXT NOT NULL, done INTEGER NOT NULL DEFAULT 0)",
    "CREATE INDEX todos_done ON todos (done)",
]);
```

```python
main = db.Client("db/main", migrations=[
    "CREATE TABLE todos (id INTEGER PRIMARY KEY, text TEXT NOT NULL, done INTEGER NOT NULL DEFAULT 0)",
    "CREATE INDEX todos_done ON todos (done)",
])
```

In Go `db.New("db/main", wasmkeep.Caller).Migrations(first, second)`, in C the fields `.migrations` and
`.migration_count` of a `wk_db`, and in Zig `wk.db.Client.init("db/main").migrations(&.{ first, second })`: the same
list, and the same requests.

- **Each migration runs once,** in its own durable transaction, before the first request that needs it. The
  request then runs as if nothing had been. Later ones cost nothing more.
- **Only ever append to the list,** and give the same one to every client of the database: keep it in one
  module. Leave the table `wasmkeep_db_migrations` alone in your own SQL.
- **A migration must leave the version before working.** While a deploy rolls, and for as long as you have
  rolled back, old code runs on the newer tables; its shorter list is accepted. Add a table or a
  column in one release, and drop the old one in a later one.
- **Run a slow one in a deploy step,** not in the first user's request: `main.migrate()` from a route of
  your own applies what is missing and says how many. What is applied stays applied if it is cut; call again.
- **Each migration must end within one event:** 30 s, and 2 s of SQLite's CPU, also in `migrate()`. One that
  takes longer is cut and undone with its instance, nobody remembers that it failed, and every
  request starts it again: the database is then down until the list changes. Change many rows from your own
  code, some thousand at a time, and keep the migrations to the tables.
- **A migration that fails** is answered to every request that brings this list, with its number and SQLite's
  message (`database answered 409: migration 2 (from 0) failed: ...`), and the request does not run. The
  database does not start it again for 30 s, unless the list changes. Those before it stay applied.
- **Two lists that part** (`migration 1 (from 0) is another one here`): the one that came first holds, and the
  other is refused until somebody acts. The usual way there is a rollback, then the text of a bad migration
  corrected; or another checkout, with other line ends: the message says at which byte the texts part, and
  shows `\r`. Put the applied text back into the list, and append the correction as a new migration.

Its settings are configuration, a `config` file of the class:

| Setting | |
| --- | --- |
| `CALLERS` | Who may use it, with commas: `front` (the app's front, not a class of that name), a class of the app (`worker`), or one actor (`worker/main`; `{name}` is the database's own name, so `worker/{name}` gives each worker its own database). Everybody in the app, if it is not set |
| `MIGRATORS` | Who of them may bring migrations. All of them, if it is not set. An aid against accidents: whoever may use the database may send it any SQL |
| `MAX_REQUEST_BYTES`, `MAX_STATEMENTS`, `MAX_SQL_BYTES`, `MAX_PARAMS`, `MAX_RESPONSE_BYTES` | [The limits](#limits) of one request |

A value that is wrong is named in the answer of every request (`500`) and in the log.

### A class of your own

In Rust you can write the class yourself, for a route of your own beside the SDK's handler, or your own code
in one transaction with the tables. It has its migrations in its code:

```rust
use wasmkeep_sdk::{db, http};

/// The schema, in order. Append to it; never edit an applied entry.
const MIGRATIONS: &[&str] = &[
    "CREATE TABLE todos (id INTEGER PRIMARY KEY, text TEXT NOT NULL, done INTEGER NOT NULL DEFAULT 0)",
    "CREATE INDEX todos_done ON todos (done)",
];

struct Db;

impl wasmkeep_sdk::Actor for Db {
    fn on_init() -> Result<(), String> {
        db::migrate(MIGRATIONS).map(drop).map_err(|e| e.to_string())
    }
}

impl http::Guest for Db {
    fn handle(request: http::IncomingRequest, out: http::ResponseOutparam) {
        db::handle(request, out);
    }
}

wasmkeep_sdk::export!(Db);
```

- **Migrations** run in `init`, each once, in its own durable
  transaction, recorded in the table `wasmkeep_db_migrations`. Only ever
  append to the list: an edited entry, or a component listing fewer
  migrations than the database has applied, fails init and applies
  nothing. Leave that table alone in your own SQL.
- **Who may call**: `db::handle_allowing(request, out, |caller| ...)` refuses callers
  you do not list; it gets `tenant/class/name` as the host sends it, the
  name percent-encoded (`room%201`), the front being `tenant/_front/main`.
- **Limits**: `db::handle_with(&limits, ...)` changes the caps below.
- **A client with migrations** may call it too, if its list is the class's own or a beginning of it.

### From a class of your own to the component

TypeScript's `db.define`, `db.handle` and `db.migrate` went in 0.22; the client stays. A class that is deployed runs on.

1. With the SDK of 0.21, the last that has the class, give every client the same list as the class (`migrations`), and
   deploy both.
2. Give the class `db.wasm`, move `limits` and `allow` to its configuration, and deploy. **Add no migration in
   this deploy:** after a rollback across it the old class would meet a longer list than its own, and the
   database would be shut for as long as you are rolled back.

The tables and what is applied stay as they are. In one step it works too, but while nodes change over
(they ask for a new version every 3 s), a request from the new client to a class of before
0.21 is refused, `400`, and runs nothing. The way back is the same two deploys the other way round.
**What a component cannot do:** your own code beside `db.handle` in one transaction. Write such a class in Rust, or
keep those tables in the storage of an actor of your own.

## The client

From any other actor of the app:

```rust
use wasmkeep_sdk::db::{self, Outcome, Statement};
use wasmkeep_sdk::params;

let main = db::Client::new("db/main");

// One write, durable when it returns: the rows it changed.
main.exec("UPDATE todos SET done = 1 WHERE id = ?1", &params![42])?;

// One read: column names, then rows of values.
let rows = main.query("SELECT id, text FROM todos WHERE done = ?1", &params![0])?;
for row in &rows.values {
    let (id, text) = (&row[0], &row[1]);
}

// Several writes in one transaction: all kept, or none.
let outcomes = main.batch(&[
    Statement::query("INSERT INTO todos (text) VALUES (?1) RETURNING id", &params!["buy milk"]),
    Statement::exec("DELETE FROM todos WHERE done = 1", &[]),
])?;
if let Outcome::Rows(r) = &outcomes[0] { /* the new id */ }

// Several reads that see the same data.
let both = main.read(&[
    Statement::query("SELECT COUNT(*) FROM todos", &[]),
    Statement::query("SELECT * FROM todos ORDER BY id DESC LIMIT 10", &[]),
])?;
```

```ts
import { db } from "@wasmkeep/sdk";

const main = new db.Client("db/main");

main.exec("UPDATE todos SET done = 1 WHERE id = ?1", [42]);           // rows changed
const { columns, rows } = main.query("SELECT id, text FROM todos WHERE done = ?1", [0]);
db.objects({ columns, rows });                                         // [{ id, text }, ...]
const [inserted, deleted] = main.batch([
  { sql: "INSERT INTO todos (text) VALUES (?1) RETURNING id", params: ["buy milk"], rows: true },
  { sql: "DELETE FROM todos WHERE done = 1" },
]);                                                                    // { columns, rows }, { changes }
main.read([{ sql: "SELECT COUNT(*) FROM todos", rows: true }]);
```

### Python, Go, C and Zig

The same calls, errors and texts, since 0.21, and the same list of migrations
([above](#the-database-class)). The class itself is `db.wasm`, or one in Rust or
TypeScript.

```python
from wasmkeep import db

main = db.Client("db/main")
main.exec("UPDATE todos SET done = 1 WHERE id = ?1", [42])  # rows changed
rows = main.query("SELECT id, text FROM todos WHERE done = ?1", [0])
rows.objects()  # [{"id": ..., "text": ...}, ...]; rows.rows has the lists
inserted, deleted = main.batch([
    db.query_stmt("INSERT INTO todos (text) VALUES (?1) RETURNING id", ["buy milk"]),
    db.exec_stmt("DELETE FROM todos WHERE done = 1"),
])  # Rows, int
main.read([db.query_stmt("SELECT COUNT(*) FROM todos")])
```

```go
import "github.com/wasmkeep/wasmkeep/sdks/go/db"

main := db.New("db/main", wasmkeep.Caller)
changed, err := main.Exec("UPDATE todos SET done = 1 WHERE id = ?1", 42)
rows, err := main.Query("SELECT id, text FROM todos WHERE done = ?1", 0)
for i := range rows.Len() {
	id, text := rows.Int(i, 0), rows.String(i, 1)
}
outcomes, err := main.Batch(
	db.QueryStmt("INSERT INTO todos (text) VALUES (?1) RETURNING id", "buy milk"),
	db.ExecStmt("DELETE FROM todos WHERE done = 1"),
) // outcomes[0].Rows, outcomes[1].Changed
both, err := main.Read(db.QueryStmt("SELECT COUNT(*) FROM todos"))
```

C, with `wasmkeep_db.c` in the build:

```c
static const wk_db main_db = {.address = "db/main"};

wk_db_error err;
uint64_t changed;
if (!wk_db_exec(&main_db, &changed, &err, "UPDATE todos SET done = 1 WHERE id = ?1", wk_int(42)))
  return wk_reply(503, "%s\n", err.message);
wk_db_rows rows;
if (!wk_db_query(&main_db, &rows, &err, "SELECT id, text FROM todos WHERE done = ?1", wk_int(0)))
  return wk_reply(503, "%s\n", err.message);
for (size_t i = 0; i < rows.count; i++) {
  int64_t id = wk_db_get_int(&rows, i, 0);
  wk_bytes text = wk_db_get_text(&rows, i, 1);
}
wk_db_rows_free(&rows);

wk_value milk = wk_text("buy milk");
wk_db_statement two[] = {
    {"INSERT INTO todos (text) VALUES (?1) RETURNING id", &milk, 1, true},
    {.sql = "DELETE FROM todos WHERE done = 1"},
};
wk_db_outcome out[2]; // out[0].rows, out[1].changed
if (wk_db_batch(&main_db, two, 2, out, &err)) wk_db_outcomes_free(out, 2);
```

Zig, with the C SDK's `wasmkeep_db.c` in the build:

```zig
const main = wk.db.Client.init("db/main");
const changed = try main.exec("UPDATE todos SET done = 1 WHERE id = ?1", .{42});
var rows = try main.query("SELECT id, text FROM todos WHERE done = ?1", .{0});
defer rows.deinit(); // rows.int(i, 0), rows.text(i, 1)

const milk = wk.db.params(.{"buy milk"});
var out: [2]wk.db.Outcome = undefined;
try main.batch(&.{
    wk.db.queryStmt("INSERT INTO todos (text) VALUES (?1) RETURNING id", &milk),
    wk.db.execStmt("DELETE FROM todos WHERE done = 1", &.{}),
}, &out);
defer for (&out) |*o| o.deinit(); // out[0].rows(), out[1].changed()
```

### In every language

- **Statements** are one SQL statement each, with `?`, `?N` or `:name`
  placeholders. In a batch, `Statement::query` / `rows: true` answers the
  statement's rows (a `SELECT`, or a write with `RETURNING`);
  `Statement::exec` / the default answers the number of rows it changed.
- **Values** are SQLite's: null, 64-bit integers, reals, text and blobs,
  exact on the way in and out. In TypeScript a safe integer binds as an
  integer and any other number as a real (`{ tag: "real", val: 2 }` binds
  a whole real); integers past 2^53 come back as `bigint`. Booleans bind
  as 1 or 0.
- **Errors**: `db::Error` / `DbError` (`*db.Error` in Go, `wk_db_error` in C, an
  error of `wk.db` in Zig) with a kind: `Sql` / `"sql"`
  (which statement, or the commit, and the host's kind: `constraint`,
  `syntax`, ...), `NotAllowed` (a statement controls the transaction),
  `TooLarge`, `Call` (the call failed, or the commit was kept locally but
  could not be made durable: a write may have been committed, so re-read
  before retrying one that is not idempotent) and `Refused`
  (`403` from a caller the database refuses, or a malformed answer).
- **Names**: a database is named by its actor address. If the name comes
  from a request (one database per tenant), check it against the names
  you serve before building the client.

If you know D1: `db.prepare(sql).bind(...).all()` is `query(sql,
params)`, `.run()` is `exec`, `db.batch([...])` is `batch`, and the rows
come back as columns and arrays (`db.objects` in TypeScript makes objects
of them).

## Consistency and failure

- **One writer.** A database runs one request at a time, so every read
  sees every write answered before it.
- **Each request is one transaction.** A batch is kept whole or not at
  all; the first failing statement rolls everything back, and so does a
  failing commit (a deferred foreign key, say). The exception is a commit
  SQLite made whose upload or fsync then failed: the client gets `Call`
  (outcome unknown), never an error saying nothing was kept. Statements that control
  the transaction (`BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT`,
  `RELEASE`) are refused before anything runs.
- **Reads never write.** A read request runs in a transaction that is
  always rolled back, so a write in it is undone.
- **Durable when answered.** A write returns once committed durably: in
  the bucket in a cluster, fsynced on one node.
- **A failed call is ambiguous**, as for any actor call: the write may
  have been committed before the answer was lost.
- **No transaction across databases**, nor with the caller's own SQLite:
  if the caller's event fails after a write, the write stays.
- **Failover**: a database is one actor, unavailable while another node
  takes it over: 15 to about 16 s after its node's last heartbeat
  ([how](cluster.md#how-it-works)).

## Limits

- **Throughput**: one actor, one request at a time, so about one durable
  write per bucket round trip (roughly 18 a second next to the bucket,
  under 2 from a desktop to R2, from the
  [actor soak](benchmarks.md#three-nodes-against-a-real-bucket); the
  database pattern was not benchmarked on its own). Batch writes, and
  **split the data into more databases** (by tenant, region or key) when
  one is not enough. It is not a shared multi-writer database.
- **Per request**, by default: a 4 MiB body, 100 statements, 100,000
  bytes of SQL and 100 parameters per statement, and an 8 MiB answer
  (blobs travel as hex, two bytes each). Over any, the request is refused
  (`TooLarge`) and nothing is kept. A TypeScript database refuses an
  answer whose values' lengths alone pass the cap before encoding any of
  it, so the refusal costs next to nothing of the CPU budget below.
- **The host's limits** bound every request too, since a request is one
  event of the database actor: its CPU budget and wall-clock time, each
  statement's time and result size, and the database's size cap. A
  TypeScript database spends more of the CPU budget encoding answers than
  a Rust one, StarlingMonkey most: prefer the Rust class for large
  answers.
- **Each request is one call**, which holds the caller's event while it
  runs.

If these limits get in the way, say so in an issue: a platform primitive
could serve the same client API later.
