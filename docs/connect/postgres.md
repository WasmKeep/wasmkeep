# PostgreSQL

Read and write your own PostgreSQL from actors and the front, through a named
[connection](connections.md). The node keeps the password and a pool of
connections.

Working apps: [`examples/pg`](../../examples/pg) in Rust and
[`examples/ts-pg`](../../examples/ts-pg) in TypeScript.

## Set it up

```toml
[connections.main]
kind = "postgres"
classes = ["orders", "_front"]  # who may use it; "_front" is the front
pool = 5                        # connections per node
```

Put the URL in a private file named `url`, then save it as a secret:

```text
postgres://shop:PASSWORD@db.example.com:5432/shop
```

```bash
wasmkeep secrets set --bucket s3://my-bucket/prod --app acme/shop \
  --key secrets.key --connection main < url
```

[Set up a connection](connections.md#set-up-a-connection) has every step, with
`wasmkeep dev` and private networks.

| Key for PostgreSQL only | Default | What it does |
| --- | --- | --- |
| `read-only` | `false` | [Reads only](#a-read-only-connection) |
| `pooler` | none | `"transaction"`: the URL is [PgBouncer's](#through-pgbouncer) |
| `transaction-timeout-ms` | `5000` | The longest [transaction with code inside](#transactions-with-code-between-statements), 1 to 10,000 |

The URL is `postgres://USER:PASSWORD@HOST:PORT/DATABASE`. The port is 5432 if
you leave it out. It takes three parameters. Any other is refused.

| Parameter | Values |
| --- | --- |
| `sslmode` | `disable`: no TLS, only inside an `--allow-connection` range. `require`, `verify-ca` and `verify-full` all verify the certificate and the host name |
| `application_name` | Any text |
| `connect_timeout` | Seconds, 10 by default, at most 60 |

Without TLS, only SCRAM-SHA-256 logins work. A server that asks for a
cleartext or MD5 password is refused.

## Call it

| Call | What it does |
| --- | --- |
| `query` | Runs one statement and returns its rows |
| `exec` | Runs one statement and returns the number of rows it changed |
| `batch` | Runs up to 100 statements in one transaction: all are kept, or none |
| `begin` | Opens a [transaction with code between its statements](#transactions-with-code-between-statements) |

TypeScript:

```ts
import * as pg from "@wasmkeep/sdk/pg";

const rows = pg.query("main", "SELECT id, total FROM orders WHERE customer = $1", [customer]);
pg.exec("main", "DELETE FROM carts WHERE customer = $1", [customer]);
pg.batch("main", [
  pg.execStmt("INSERT INTO orders (key, customer) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING", [key, customer]),
  pg.queryStmt("SELECT customer FROM orders WHERE key = $1", [key]),
]);
```

Rust:

```rust
use wasmkeep_sdk::pg::{self, params};

let rows = pg::query("main", "SELECT id, total FROM orders WHERE customer = $1", &params![customer])?;
let changed = pg::exec("main", "DELETE FROM carts WHERE customer = $1", &params![customer])?;
let outcomes = pg::batch("main", &[
    pg::exec_stmt("INSERT INTO orders (key, customer) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING", &params![key, customer]),
    pg::query_stmt("SELECT customer FROM orders WHERE key = $1", &params![key]),
])?;
```

<details>
<summary>Python, Go, C and Zig</summary>

```python
from wasmkeep import pg

rows = pg.query("main", "SELECT id, total FROM orders WHERE customer = $1", [customer])
pg.exec("main", "DELETE FROM carts WHERE customer = $1", [customer])
pg.batch("main", [
    pg.exec_stmt("INSERT INTO orders (key, customer) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING", [key, customer]),
    pg.query_stmt("SELECT customer FROM orders WHERE key = $1", [key]),
])
```

```go
// import "github.com/wasmkeep/wasmkeep/sdks/go/pg"
rows, err := pg.Query("main", "SELECT id, total FROM orders WHERE customer = $1", customer)
_, err = pg.Exec("main", "DELETE FROM carts WHERE customer = $1", customer)
outcomes, err := pg.Batch("main",
	pg.ExecStmt("INSERT INTO orders (key, customer) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING", key, customer),
	pg.QueryStmt("SELECT customer FROM orders WHERE key = $1", key))
```

C and Zig need the C SDK's `wasmkeep_connect.c` in the build.

```c
wk_pg_rows rows;
if (!wk_pg_query(&rows, "main", "SELECT id, total FROM orders WHERE customer = $1", wk_pg_text(customer)))
  return wk_reply(503, "%s\n", wk_error());
wk_pg_rows_free(&rows);
int64_t changed = wk_pg_exec("main", "DELETE FROM carts WHERE customer = $1", wk_pg_text(customer));
```

```zig
var rows = try wk.pg.query("main", "SELECT id, total FROM orders WHERE customer = $1", .{customer}, .{});
defer rows.deinit();
_ = try wk.pg.exec("main", "DELETE FROM carts WHERE customer = $1", .{customer}, .{});
```

</details>

- **Never put text from a request into the SQL.** Pass each value as a
  parameter: `$1`, `$2`.
- `numeric` comes back as exact text, `timestamptz` as microseconds since 1970,
  `bytea` as bytes. A type without its own case is text: write `$1::inet` to
  send one. The [API reference](../reference/api.md#interface-connectpostgres)
  has every type.
- The node refuses statements that control the transaction or the session:
  `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `PREPARE TRANSACTION`, `SET`,
  `RESET`, `LISTEN` and `COPY`. `SET LOCAL` works inside a batch or a
  transaction.

## Make a write safe to repeat

[An event can run again](connections.md#make-every-write-safe-to-repeat). Give
each write a key, and let the database refuse the second copy:

```sql
INSERT INTO orders (key, customer, item) VALUES ($1, $2, $3)
ON CONFLICT (key) DO NOTHING
```

`exec` answers 1 for a new order and 0 for a key it has seen. On 0, read the
saved order. Confirm it only if the customer and the item are the same.
Otherwise answer `409`.

A second change must depend on the first. Put both in one statement:

```sql
WITH new AS (
    INSERT INTO orders (key, customer, item) VALUES ($1, $2, $3)
    ON CONFLICT (key) DO NOTHING
    RETURNING customer
)
INSERT INTO customers (customer, orders) SELECT customer, 1 FROM new
ON CONFLICT (customer) DO UPDATE SET orders = customers.orders + 1
```

**No fencing:** an old node can still write for a moment after another node
took the actor. If that matters, compare a version column in the `UPDATE`.

## What an error means

The [common errors](connections.md#what-an-error-means) apply. PostgreSQL adds:

| Error | What happened | Call again? |
| --- | --- | --- |
| `sql` | The server refused the statement. Nothing was kept | After you fix the cause |

Match on `sqlstate`, never on the text: `23505` is a unique violation. In a
batch, the error also has the number of the statement that failed. The
server's own message is
[in the node's log](connections.md#read-the-servers-own-message).

- **A batch that is cut** is kept whole or not at all. If the node stops before
  `COMMIT`, PostgreSQL rolls it back. If the answer to `COMMIT` is lost, you get
  `unknown-outcome`.
- **An answer over a limit** gives `too-large`, but the statement ran. To undo
  the write in that case, put an `INSERT ... RETURNING` in a `batch` of one.

## Transactions with code between statements

Use `begin` when your code must decide between two statements. If it does not,
use `batch`: it holds the locks for less time.

```ts
import * as pgTransactions from "@wasmkeep/sdk/pg-transactions";

const tx = pgTransactions.begin("main");
try {
  const rows = tx.query("SELECT stock FROM items WHERE id = $1 FOR UPDATE", [item]);
  // ... decide ...
  tx.exec("UPDATE items SET stock = stock - 1 WHERE id = $1", [item]);
  tx.commit();
} finally {
  tx.close(); // rolls back if not committed
}
```

```rust
let tx = pg::begin("main")?;
let rows = tx.query("SELECT stock FROM items WHERE id = $1 FOR UPDATE", &params![item])?;
// ... decide ...
tx.exec("UPDATE items SET stock = stock - 1 WHERE id = $1", &params![item])?;
tx.commit()?; // dropped instead, it is rolled back
```

| Language | Begin | Roll back unless committed |
| --- | --- | --- |
| Python | `pg_transactions.begin("main")` | A `with` block |
| Go | `pg.Begin("main")` | `defer tx.Close()` |
| C | `wk_pg_begin` | `wk_pg_close` |
| Zig | `wk.pg.begin("main", .{})` | `defer tx.deinit()` |

- **Keep it short.** Do not call another actor or an outside API inside. Others
  wait for your locks.
- **One at a time.** An event can have one open transaction. A second `begin`
  gets `not-allowed`, and so do `query`, `exec` and `batch` on the same
  connection.
- **5 s at most**, or `transaction-timeout-ms`. After that the node rolls it
  back, and later calls answer `timeout`.
- **It is rolled back** when the event ends without a commit.
- **After an error, roll it back.** PostgreSQL's own errors make a commit
  impossible. But if the node refused a statement before sending it, a `commit`
  still keeps the statements before.
- **`commit` can answer `unknown-outcome`.** It may have been kept. Use
  [a key](#make-a-write-safe-to-repeat).
- It uses one connection of the pool. At most `pool - 1` transactions run at
  once, or 1 when `pool` is 1.

## Several servers

### Follow the primary after a failover

List the hosts in the URL: `USER:PASSWORD@db1:5432,db2:5432/shop`. The node
uses the one that accepts writes. After a failover it moves to the new primary.
You restart nothing.

| During the failover | The call gets |
| --- | --- |
| It had been sent | `unknown-outcome` |
| It had not been sent | `unavailable` |
| The old primary is now a standby | `sql` with `25006`. Nothing was written: call again |
| No host accepts writes | `unavailable` |

**A write that PostgreSQL confirmed can be missing on the new primary**, if you
use asynchronous replication. Only PostgreSQL's settings
`synchronous_commit` and `synchronous_standby_names` prevent this.

With one host, the node uses it whether it accepts writes or not.

### A read-only connection

With `read-only = true`:

- `exec`, `batch` and `begin` get `not-allowed`;
- the server refuses a write hidden in a `query`, with `25006`;
- with several hosts, the node prefers a standby.

A standby can be behind: a row that you just wrote may not be there yet.

## Through PgBouncer

Set `pooler = "transaction"` when the URL reaches PgBouncer, or a pooler like
it, in transaction mode. Without it, the connection fails: the pooler refuses
the node's start settings. Neon and Supavisor do this too.

**Two things are no longer done for you:**

1. **Sessions are not reset between callers.** A session setting, an advisory
   lock or a temporary table can reach another actor or app. Give this
   connection a role that cannot change what matters to others. Use
   `SET LOCAL` and `pg_advisory_xact_lock`, which end with the transaction.
2. **No server timeouts are set.** Set them on the role:

   ```sql
   ALTER ROLE shop_orders SET statement_timeout = '31s';
   ALTER ROLE shop_orders SET idle_in_transaction_session_timeout = '31s';
   ```

Keep the server's defaults for `IntervalStyle` (`postgres`),
`extra_float_digits` (1) and `bytea_output` (`hex`).

If the pooler itself cuts a call, for example with "server conn crashed?" or
"query_wait_timeout", you get `unknown-outcome`. A batch cut before its
`COMMIT` is rolled back, and the text says so.

## The database user

Give each connection its own role, with only the rights its classes need:

```sql
CREATE ROLE shop_orders LOGIN PASSWORD '...' CONNECTION LIMIT 40;
GRANT SELECT, INSERT, UPDATE ON orders, customers TO shop_orders;
```

- Set `CONNECTION LIMIT` above [nodes x `pool`](connections.md#pools).
- No superuser and no `pg_signal_backend`: such a role can end other sessions.
- Do not grant `CREATE` or a role membership that it does not need.

**Some things pass from one actor to the next.** After each call the node runs
`DISCARD ALL`. It resets settings, temporary tables, prepared statements and
locks. It does not reset:

| What stays | Prevent it |
| --- | --- |
| Named `dblink` connections, `postgres_fdw` connections | Do not install the extension, or revoke its use |
| `SD`, `GD` (PL/Python) and `%_SHARED` (PL/Perl) | Revoke `EXECUTE` on those functions |
| A library loaded with `LOAD` | The role can load only from `$libdir/plugins`: keep nothing there that you do not trust |
| The role's own defaults: a role can run `ALTER ROLE CURRENT_USER SET ...` | Watch `pg_db_role_setting` |

```sql
REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA dblink_schema FROM PUBLIC, shop_orders;
REVOKE USAGE ON FOREIGN SERVER remote FROM shop_orders;
REVOKE EXECUTE ON FUNCTION cache_in_gd(text) FROM PUBLIC, shop_orders;  -- a PL/Python function
SELECT setconfig FROM pg_db_role_setting WHERE setrole = 'shop_orders'::regrole;
```

Everybody can run a function by default, so revoke from `PUBLIC` too.

## Limits

| Limit | Value |
| --- | --- |
| Rows in an answer | 10,000, or a lower `max-rows` |
| Bytes in an answer | 8 MiB, or a lower `max-bytes` |
| Bytes in a request | 4 MiB. Each parameter counts for at least 8 bytes |
| Statements in a batch | 100 |
| Time of a call | 5 s by default, or `timeout-ms` in the call's options. Never past the event's end |
| Time of a statement at the server | 31 s, if the node dies or freezes |

Pool sizes, waiting and the circuit breaker are in
[How connections work](connections.md#pools).
