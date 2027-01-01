# A database kept by one actor

Every actor has its own SQLite database. Use this page when several actors need
the **same** tables: users, orders, a catalogue. One actor keeps the tables,
and the others send it SQL. It works like a Cloudflare D1 database, and you
need no other server.

You write no code for that actor. The release has it ready: `db.wasm`.

Working apps: [`examples/db`](../../examples/db) in Rust and
[`examples/ts-db`](../../examples/ts-db) in TypeScript.

> **Never put text from a request into the SQL.** The database runs any SQL
> that it receives from your app. Pass each value as a parameter, `?1`.
> Requests from outside get `403`.

## Set it up

1. Take `db.wasm` from `wasmkeep-components-<version>.tar.gz` of the
   [release](https://github.com/WasmKeep/wasmkeep/releases).
2. Add it to your [project file](../reference/project-file.md), beside your own
   class:

   ```toml
   [classes.db]
   component = "db.wasm"
   access = "internal"

   [classes.app]
   component = "app.wasm"
   access = "open"
   ```

3. Give your client the tables, as a list of migrations:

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

Each name is one database: `db/main`, `db/eu`, or one for each tenant. If the
name comes from a request, check it first against the names that you serve.

| Language | The client with its migrations |
| --- | --- |
| Rust | `db::Client::new("db/main").migrations(&[first, second])` |
| Python | `db.Client("db/main", migrations=[first, second])` |
| Go | `db.New("db/main", wasmkeep.Caller).Migrations(first, second)` |
| C | The fields `.migrations` and `.migration_count` of a `wk_db` |
| Zig | `wk.db.Client.init("db/main").migrations(&.{ first, second })` |

## Call it

| Call | What it does | In D1 |
| --- | --- | --- |
| `query` | Reads: column names and rows | `.all()` |
| `exec` | One write. Returns the number of rows it changed | `.run()` |
| `batch` | Several writes in one transaction: all are kept, or none | `db.batch([...])` |
| `read` | Several reads that see the same data | |

TypeScript:

```ts
main.exec("UPDATE todos SET done = 1 WHERE id = ?1", [42]);
const { columns, rows } = main.query("SELECT id, text FROM todos WHERE done = ?1", [0]);
db.objects({ columns, rows });                                         // [{ id, text }, ...]
const [inserted, deleted] = main.batch([
  { sql: "INSERT INTO todos (text) VALUES (?1) RETURNING id", params: ["buy milk"], rows: true },
  { sql: "DELETE FROM todos WHERE done = 1" },
]);                                                                    // { columns, rows }, { changes }
main.read([{ sql: "SELECT COUNT(*) FROM todos", rows: true }]);
```

Rust:

```rust
use wasmkeep_sdk::db::{self, Outcome, Statement};
use wasmkeep_sdk::params;

let main = db::Client::new("db/main");
main.exec("UPDATE todos SET done = 1 WHERE id = ?1", &params![42])?;
let rows = main.query("SELECT id, text FROM todos WHERE done = ?1", &params![0])?;
for row in &rows.values {
    let (id, text) = (&row[0], &row[1]);
}
let outcomes = main.batch(&[
    Statement::query("INSERT INTO todos (text) VALUES (?1) RETURNING id", &params!["buy milk"]),
    Statement::exec("DELETE FROM todos WHERE done = 1", &[]),
])?;
if let Outcome::Rows(r) = &outcomes[0] { /* the new id */ }
let both = main.read(&[
    Statement::query("SELECT COUNT(*) FROM todos", &[]),
    Statement::query("SELECT * FROM todos ORDER BY id DESC LIMIT 10", &[]),
])?;
```

<details>
<summary>Python, Go, C and Zig</summary>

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

C and Zig need the C SDK's `wasmkeep_db.c` in the build.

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

</details>

- Placeholders are `?`, `?N` or `:name`. One statement in each text.
- In TypeScript, a whole number below 2^53 is stored as an integer and any
  other number as a real. Pass a larger integer as a `bigint`. It comes back as
  one. Use `{ tag: "real", val: 2 }` for a whole real. Booleans become 1 or 0.
- `BEGIN`, `COMMIT`, `END`, `ROLLBACK`, `SAVEPOINT` and `RELEASE` are refused.

## Change the tables

Add a new migration at the end of the list. Each one runs once, before the
first request that needs it.

- **Never change or remove an applied migration.** Keep one list, in one module,
  for every client of the database.
- **The old version of your code must still work on the new tables.** It runs
  during a deploy and after a rollback. Add a column in one release, and drop
  the old one in a later release.
- **Run a slow migration on purpose**: call `main.migrate()` from a route of
  your own after the deploy.
- **A migration must end within 30 s, and 2 s of SQLite's CPU.** A longer one is
  undone, and every request starts it again: the database is down until you
  change the list. To change many rows, use your own code, some thousand rows
  at a time.
- Do not touch the table `wasmkeep_db_migrations`.

| You see | What to do |
| --- | --- |
| `database answered 409: migration 2 (from 0) failed: ...` | Fix that migration. Those before it stay. The database tries again after 30 s, or at once with a new list |
| `migration 1 (from 0) is another one here` | Two clients have different lists. The first one won. Put its text back, and add your correction as a new migration. The message shows where the texts differ, line ends too |

## Choose who may use it

Settings are plain configuration, in the class's
[`config`](../reference/project-file.md#front-and-classesname) file:

| Setting | What it does | Default |
| --- | --- | --- |
| `CALLERS` | Who may send SQL, separated by commas: `front` for the app's front, a class such as `worker`, or one actor such as `worker/main`. `worker/{name}` gives each worker the database of its own name | Everybody in the app |
| `MIGRATORS` | Which of them may bring migrations. It prevents accidents only: whoever may use the database can send any SQL | All of them |
| `MAX_REQUEST_BYTES`, `MAX_STATEMENTS`, `MAX_SQL_BYTES`, `MAX_PARAMS`, `MAX_RESPONSE_BYTES` | [The limits](#limits) of a request | See below |

With a wrong value, every request gets a `500` that names it.

## What an error means

The error is `db::Error` in Rust, `DbError` in TypeScript, `*db.Error` in Go
and `wk_db_error` in C. Its kind says what happened:

| Kind | What happened | Kept? |
| --- | --- | --- |
| `Sql` | SQLite refused a statement or the commit. It says which one, and why: `constraint`, `syntax` and others | Nothing |
| `NotAllowed` | A statement controls the transaction | Nothing |
| `TooLarge` | The request is over a limit | Nothing |
| `Refused` | `403`: this caller may not use the database. `409`: a migration failed | Nothing of the request. [Migrations](#change-the-tables) before the failed one stay |
| `Call` | The call failed, the write could not be confirmed as saved, or the answer could not be read | **Unknown.** Read again before you repeat a write |

## Consistency and failure

- **One request at a time.** Each read sees every write that was answered
  before it.
- **One request is one transaction.** The first statement that fails undoes all
  of it.
- **A write is safe when it is answered**: in the bucket in a cluster, on disk
  on a single node. If you give the class `writes = "peer-held"`, it is on two
  nodes, and in the bucket a little later.
- **A read changes nothing.** A write inside `query` or `read` is undone.
- **There is no transaction across two databases**, or with the caller's own
  data. If your event fails after a write, the write stays.
- **When its node dies**, the database is away until another node takes it.
  See [when a node dies](../operate/failover-and-scaling.md).

## Limits

**One database does about one saved write per round trip to the bucket.** To do
more, put several writes in one `batch`, or split the data into more databases,
by tenant or region. This pattern was not benchmarked on its own.

| Limit of a request | Default |
| --- | --- |
| Size of the request | 4 MiB |
| Statements | 100 |
| SQL, in a statement | 100,000 bytes |
| Parameters, in a statement | 100 |
| Size of the answer | 8 MiB. A blob counts double |

The [limits of an actor](../reference/limitations.md) apply too, such as 1 GiB
for a database. The caller's event waits during each request.

## Write the class yourself in Rust

Do this to run your own code in the same transaction as the tables, or to add
your own route. `db.wasm` cannot do that.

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

- `db::handle_allowing(request, out, |caller| ...)` chooses the callers. You get
  `tenant/class/name`, with the name percent-encoded: `room%201`. The front is
  `tenant/_front/main`.
- `db::handle_with(&limits, ...)` changes the limits.
- A client's list of migrations must be the class's own, or the start of it.
- **A rollback to a version with fewer migrations does not start.** The class
  refuses the database until the lists agree.

To move from your own class to `db.wasm`, use two deploys:

1. Give every client the same migrations as your class, and deploy both.
2. Switch the class to `db.wasm`, move its limits and callers to the `config`
   file, and deploy. **Add no migration in this deploy.** Otherwise a rollback
   leaves the database unavailable.

The tables stay. To go back, reverse the two deploys in order.

[ADR 0029](../adr/0029-a-database-client-as-an-sdk-pattern.md) has the design
and the wire format.
