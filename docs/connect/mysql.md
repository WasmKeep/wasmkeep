# MySQL and MariaDB

Read and write your own MySQL or MariaDB from actors and the front, through a
named [connection](connections.md). The node keeps the password and a pool of
connections.

Working app: [`examples/mysql`](../../examples/mysql) in Rust. Tested with
MySQL 8.4 and MariaDB 11.8.

## Set it up

```toml
[connections.main]
kind = "mysql"
classes = ["orders", "_front"]  # who may use it; "_front" is the front
pool = 5                        # connections per node
```

Put the URL in a private file named `url`, then save it as a secret:

```text
mysql://shop:PASSWORD@db.example.com:3306/shop
```

```bash
wasmkeep secrets set --bucket s3://my-bucket/prod --app acme/shop \
  --key secrets.key --connection main < url
```

[Set up a connection](connections.md#set-up-a-connection) has every step, with
`wasmkeep dev` and private networks.

| Key for MySQL | Default | What it does |
| --- | --- | --- |
| `read-only` | `false` | [Reads only](#a-read-only-connection) |

The port is 3306 if you leave it out. The URL takes two parameters. Any other
is refused.

| Parameter | Values |
| --- | --- |
| `ssl-mode` | `DISABLED`: no TLS, only inside an `--allow-connection` range. `REQUIRED`, `VERIFY_CA` and `VERIFY_IDENTITY` all verify the certificate and the host name |
| `connect_timeout` | Seconds, 10 by default, at most 60 |

**Without TLS on MySQL 8**, a login can fail after the server restarts or the
password changes. [TLS and login](#tls-and-login) says what to do.

## Call it

| Call | What it does |
| --- | --- |
| `query` | Runs one statement and returns its rows |
| `exec` | Runs one statement. Returns the number of rows it matched, and the new `AUTO_INCREMENT` value |
| `batch` | Runs up to 100 statements in one transaction: all are kept, or none |

TypeScript:

```ts
import * as mysql from "@wasmkeep/sdk/mysql";

const rows = mysql.query("main", "SELECT id, total FROM orders WHERE customer = ?", [customer]);
const { rows: placed, lastInsertId } = mysql.exec("main",
  "INSERT IGNORE INTO orders (idempotency_key, customer, item) VALUES (?, ?, ?)", [key, customer, item]);
```

Rust:

```rust
use wasmkeep_sdk::mysql::{self, params};

let rows = mysql::query("main", "SELECT id, total FROM orders WHERE customer = ?", &params![customer])?;
let placed = mysql::exec(
    "main",
    "INSERT IGNORE INTO orders (idempotency_key, customer, item) VALUES (?, ?, ?)",
    &params![key, customer, item],
)?; // placed.rows is 1 for a new row
let outcomes = mysql::batch("main", &[
    mysql::exec_stmt("INSERT IGNORE INTO orders (idempotency_key, customer, item) VALUES (?, ?, ?)", &params![key, customer, item]),
    mysql::query_stmt("SELECT id, customer, item FROM orders WHERE idempotency_key = ?", &params![key]),
])?;
```

<details>
<summary>Python, Go, C and Zig</summary>

```python
from wasmkeep import mysql

rows = mysql.query("main", "SELECT id, total FROM orders WHERE customer = ?", [customer])
placed = mysql.exec("main", "INSERT IGNORE INTO orders (idempotency_key, item) VALUES (?, ?)", [key, item])
placed.rows, placed.last_insert_id
```

```go
// import "github.com/wasmkeep/wasmkeep/sdks/go/mysql"
rows, err := mysql.Query("main", "SELECT id, total FROM orders WHERE customer = ?", customer)
placed, err := mysql.Exec("main", "INSERT IGNORE INTO orders (idempotency_key, item) VALUES (?, ?)", key, item)
```

C and Zig need the C SDK's `wasmkeep_connect.c` in the build.

```c
wk_mysql_changed placed;
if (!wk_mysql_exec(&placed, "main", "INSERT IGNORE INTO orders (idempotency_key, item) VALUES (?, ?)",
                   wk_mysql_text(key), wk_mysql_text(item)))
  return wk_reply(503, "%s\n", wk_error());
```

```zig
var rows = try wk.mysql.query("main", "SELECT id, total FROM orders WHERE customer = ?", .{customer}, .{});
defer rows.deinit();
```

</details>

- **Never put text from a request into the SQL.** Pass each value as a
  parameter: `?`.
- **Use InnoDB tables in a batch.** A write to a MyISAM table stays even when
  the batch fails.
- There are no transactions with your code between the statements.
- An `UPDATE` counts a row that already had the new value.
- `LAST_INSERT_ID()` in a later call reads another session. Use the value that
  `exec` returns.

### Statements that are refused

These get `not-allowed`, and nothing is sent:

| Refused | Statements |
| --- | --- |
| Always | `START`, `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `RELEASE`, `XA`, `SET`, `USE`, `LOCK`, `UNLOCK`, `LOAD`, `HANDLER`, `PREPARE`, `EXECUTE`, `DEALLOCATE`, `RESET`, `FLUSH`, `KILL`, `SHUTDOWN`, `RESTART` |
| Always | Several statements in one string, MariaDB blocks (`IF`, `CASE`, `LOOP`, `WHILE`, `REPEAT`, `FOR`), a `/*!` or `/*M!` comment before the first word |
| In a batch. Use `exec` | `CREATE`, `ALTER`, `DROP`, `RENAME`, `TRUNCATE`, `GRANT`, `REVOKE`, `ANALYZE`, `OPTIMIZE`, `REPAIR`, `INSTALL`, `UNINSTALL`, `CACHE`, `CHECK`, `STOP`, `CHANGE`, `PURGE`, `IMPORT`, `CLONE`: MySQL commits them on its own |

**Do not `CALL` a procedure that commits in a batch.** What ran before stays,
even if the batch fails later. The node answers `unknown-outcome` when it sees
this, but it cannot see it if the procedure starts a new transaction. A
procedure that returns rows gives an error.

### Values

| MySQL | Rust | TypeScript |
| --- | --- | --- |
| `TINYINT` to `BIGINT` | `i64` | `bigint` |
| The same `UNSIGNED`, `YEAR` | `u64` | `bigint` |
| `FLOAT`, `DOUBLE` | `f32`, `f64` | `number` |
| `DECIMAL` | `String`, exact | `string`, exact |
| `CHAR`, `VARCHAR`, `TEXT`, `ENUM`, `SET` | `String` | `string` |
| `BINARY`, `VARBINARY`, `BLOB`, `BIT`, spatial, `VECTOR` | `Vec<u8>` | `Uint8Array` |
| `JSON`. MariaDB's is `LONGTEXT`, so text | `String` | `string` |
| `DATE` | `String`: `2026-11-14` | `string` |
| `TIME` | `String`: `-838:59:59` | `string` |
| `DATETIME`, `TIMESTAMP` | `String`: `2026-11-14T13:05:00.25` | `string` |

Each session uses UTC, so a `TIMESTAMP` is in UTC.

## Make a write safe to repeat

[An event can run again](connections.md#make-every-write-safe-to-repeat). Give
each write a unique key, and use `INSERT IGNORE`. When it changes no row, read
the saved one:

```sql
SELECT id, idempotency_key, customer, item FROM orders WHERE idempotency_key = ?
```

- Compare the key, the customer and the item in your code. A MySQL index can
  see `ABC` and `abc` as the same key. If something differs, answer `409`. If
  the row is missing, report an error.
- Check the lengths first. `INSERT IGNORE` can cut a value that is too long.
- A batch goes on when a statement changes no row. So a second write, such as
  a stock count, must itself check that the order is new.

## What an error means

The [common errors](connections.md#what-an-error-means) apply. MySQL adds:

| Error | What happened | Call again? |
| --- | --- | --- |
| `sql` | The server refused the statement. Nothing was kept | After you fix the cause |

Match on `code` or `sqlstate`, never on the text: `1062` and `23000` are a
duplicate key. The server's own message is
[in the node's log](connections.md#read-the-servers-own-message).

- **A batch that is cut** before `COMMIT` is rolled back. If the answer to
  `COMMIT` is lost, you get `unknown-outcome`.
- **After a timeout**, the node sends `KILL QUERY` on a second connection. If
  that fails, a write can go on. If a proxy shares one address between several
  servers, that can stop another query of the same user. Use a proxy that keeps
  a client on one server, or connect to the server.

## Several servers

### Follow the primary after a failover

List the hosts in the URL: `mysql://USER:PASSWORD@db1:3306,db2:3306/shop`. The
node uses one that accepts writes. After a failover it moves to the new
primary. You restart nothing.

**Set `super_read_only` on replicas and on an old primary.** The node looks
only at `read_only` and `super_read_only`. Without them it takes the server
for a primary and writes to it.

| During the failover | The call gets |
| --- | --- |
| It had been sent | `unknown-outcome` |
| It had not been sent | `unavailable` |
| The old primary is now read-only | `sql` with `1290`, or `1836` on MariaDB. Nothing was written: call again |
| No host accepts writes | `unavailable` |

With one host, the node uses it whether it accepts writes or not.

### A read-only connection

With `read-only = true`:

- `exec` and `batch` get `not-allowed`;
- the server refuses a write hidden in a `query`, with `1792`;
- with several hosts, the node prefers a replica. A replica can be behind.

## TLS and login

The node supports `caching_sha2_password`, the default of MySQL 8, and
`mysql_native_password`, the default of MariaDB. Any other login method is
refused and logged as `auth`.

**Use TLS.** Without it, `caching_sha2_password` works only when the server
already remembers the password. That memory is lost when the server restarts or
the password changes. If you cannot use TLS, do one of these:

- log in once over TLS after each start:
  `mysql --ssl-mode=REQUIRED -u shop -p`;
- give the user `mysql_native_password`, where the server allows it.

## The database user

Give each connection its own user, with only the rights its classes need:

```sql
CREATE USER 'shop_orders'@'10.0.%' IDENTIFIED BY '...' WITH MAX_USER_CONNECTIONS 40;
GRANT SELECT, INSERT, UPDATE ON shop.orders TO 'shop_orders'@'10.0.%';
```

- Set `MAX_USER_CONNECTIONS` above [nodes x `pool`](connections.md#pools), with
  a few more per node for `KILL QUERY`.
- **No `CONNECTION_ADMIN`, `SUPER` or `PROCESS`.** The first two can write past
  `read_only`. A user can also end its own other sessions from a procedure.
- No `FILE`, and no `CREATE ROUTINE` unless a class needs it.

The node resets the session after each call: variables, locks, temporary
tables and prepared statements never reach the next caller. A global variable
that a user changed stays.

## Limits

| Limit | Value |
| --- | --- |
| Rows in an answer | 10,000, or a lower `max-rows` |
| Bytes in an answer | 8 MiB, or a lower `max-bytes` |
| Bytes in a request | 4 MiB |
| Statements in a batch | 100 |
| Parameters in a statement | 65,535 |
| Time of a call | 5 s by default, or the timeout in the call's options. Never past the event's end |
| Time of a statement at the server | 31 s, if the node dies or freezes. On MySQL this limits only `SELECT` |

Pool sizes, waiting and the circuit breaker are in
[How connections work](connections.md#pools).
