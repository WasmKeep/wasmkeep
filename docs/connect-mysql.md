# MySQL and MariaDB through a connection

An app reaches an external MySQL or MariaDB through a **connection**: a
binding the app declares by name, whose URL (hosts, user, password,
database) is a secret only the node reads. Actors and the front call
`query`, `exec` and `batch` on the binding; the node keeps a pool of
connections, checks where they may go, and resets each one before the
next caller. The design is
[ADR 0032](adr/0032-external-databases-and-brokers.md); this page is how
to use it, and what it does and does not promise. It works as the
[PostgreSQL connector](connect-postgres.md) does, and says here only where
MySQL differs.

Example: [`examples/mysql`](../examples/mysql) (Rust). Tested against
MySQL 8.4 and MariaDB 11.8.

## Declare the binding, set its URL

In the [project file](project-file.md):

```toml
[connections.main]
kind = "mysql"
classes = ["orders", "_front"]  # who may call it; "_front" is the front
pool = 5                        # connections per node (default 5)
max-rows = 10000                # optional, at most the default
max-bytes = 8388608             # optional, at most the default (8 MiB)
read-only = false               # optional: see "A read-only binding"
```

For how `pool` adds up across nodes and what a call does when none is free, see [Connections: many actors, one database](connections.md).

The URL is a secret of the binding's name, set as for PostgreSQL
(`wasmkeep secrets set --connection main`, `--connection main=FILE` on a
node, `[dev] connections` locally). It is
`mysql://` followed by `user:password@host:port/database` (port 3306 when it gives none),
with only these parameters: `ssl-mode` (`DISABLED`, `REQUIRED`,
`VERIFY_CA`, `VERIFY_IDENTITY`; any case) and `connect_timeout` (seconds).
Anything else is refused when the secret is set, naming the binding and
the reason, never a part of the URL. Up to eight hosts may be listed,
separated by commas (`user:password@db1:3306,db2/shop`): see
[Failover](#failover).

## Call it

Rust ([`wasmkeep_sdk::mysql`](../crates/wasmkeep-sdk/README.md#mysql)):

```rust
use wasmkeep_sdk::mysql::{self, params};

let rows = mysql::query("main", "SELECT id, total FROM orders WHERE customer = ?", &params![customer])?;
let placed = mysql::exec(
    "main",
    "INSERT IGNORE INTO orders (idempotency_key, customer, item) VALUES (?, ?, ?)",
    &params![key, customer, item],
)?;
// A new row has placed.rows == 1. On zero rows, check the saved order below.
let outcomes = mysql::batch("main", &[
    mysql::exec_stmt("UPDATE stock SET n = n - 1 WHERE item = ? AND n > 0", &params![item]),
    mysql::exec_stmt("INSERT INTO picks (order_id, item) VALUES (?, ?)", &params![id, item]),
])?;
```

TypeScript ([`@wasmkeep/sdk/mysql`](../sdks/typescript/README.md#mysql)):

```ts
import * as mysql from "@wasmkeep/sdk/mysql";

const rows = mysql.query("main", "SELECT id, total FROM orders WHERE customer = ?", [customer]);
const { rows: placed, lastInsertId } = mysql.exec("main",
  "INSERT IGNORE INTO orders (idempotency_key, customer, item) VALUES (?, ?, ?)", [key, customer, item]);
```

Python (`wasmkeep.mysql`), Go (the package `sdks/go/mysql`), C and Zig (with the
C SDK's `wasmkeep_connect.c` in the build):

```python
from wasmkeep import mysql

rows = mysql.query("main", "SELECT id, total FROM orders WHERE customer = ?", [customer])
placed = mysql.exec("main", "INSERT IGNORE INTO orders (idempotency_key, item) VALUES (?, ?)", [key, item])
placed.rows, placed.last_insert_id
```

```go
rows, err := mysql.Query("main", "SELECT id, total FROM orders WHERE customer = ?", customer)
placed, err := mysql.Exec("main", "INSERT IGNORE INTO orders (idempotency_key, item) VALUES (?, ?)", key, item)
```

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

One contract test asks every SDK the same questions of a real MySQL, and holds
each answer against Rust's.

- Statements are prepared and run over the binary protocol: every value
  is a parameter (`?`), and keeps its type both ways. SQL comes from your
  code, never from a request.
- `exec` answers the rows the statement **matched** (an `UPDATE` that sets
  a row to the value it had counts it, as PostgreSQL counts), and the
  `AUTO_INCREMENT` value it generated, if any: MySQL has no `RETURNING`,
  and `LAST_INSERT_ID()` in a later call would read another session.
- `query` and `exec` run one statement with autocommit; `batch` runs up to
  100 in one transaction (`START TRANSACTION` ... `COMMIT`), in order, with
  no code between them: all kept, or none, **for tables of a
  transactional engine** (InnoDB). A write to a MyISAM table in a batch is
  kept whatever happens to the rest. There are no transactions across
  calls.
- Refused with `not-allowed` before anything is sent: a statement that
  controls the transaction, the session or the server (`START`, `BEGIN`,
  `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `RELEASE`, `XA`, `SET`, `USE`, `LOCK`,
  `UNLOCK`, `LOAD`, `HANDLER`, `PREPARE`, `EXECUTE`, `DEALLOCATE`,
  `RESET`, `FLUSH`, `KILL`, `SHUTDOWN`, `RESTART`), an executable comment
  (`/*!`, `/*M!`) before the first word, an empty statement, a block of
  statements (MariaDB's `IF`, `CASE`, `LOOP`, `WHILE`, `REPEAT`, `FOR`),
  and several statements in one string (after an executable comment, any `;` but a
  last one counts as several; and a statement that is not a plain one,
  such as MariaDB's `DO`, must be one whatever the server's `sql_mode`
  makes of a backslash). In a `batch`, also the statements MySQL
  commits on its own (`CREATE`, `ALTER`, `DROP`, `RENAME`, `TRUNCATE`,
  `GRANT`, `REVOKE`, `ANALYZE`, `OPTIMIZE`, `REPAIR`, `INSTALL`,
  `UNINSTALL`, `CACHE`, `CHECK`, `STOP`, `CHANGE`, `PURGE`, `IMPORT`,
  `CLONE`): run them with `exec`. A stored procedure that
  commits or opens a transaction is not seen by the check: do not `CALL`
  one in a batch. If a statement ends the batch's transaction anyway, the
  node sees it in the server's answer, sends nothing more and answers
  `unknown-outcome`: what ran before it may have been kept.
- `LOAD DATA LOCAL` and several results per statement are never asked
  for: a procedure that returns rows answers an error.
- Values:

  | MySQL | WIT case | Rust | TypeScript |
  | --- | --- | --- | --- |
  | `TINYINT` ... `BIGINT` | `int64` | `i64` | `bigint` |
  | the same `UNSIGNED`, `YEAR` | `uint64` | `u64` | `bigint` |
  | `FLOAT`, `DOUBLE` | `float32`, `float64` | `f32`, `f64` | `number` |
  | `DECIMAL` | `decimal`, exact text | `String` | `string` |
  | `CHAR`, `VARCHAR`, `TEXT`, `ENUM`, `SET` | `text` | `String` | `string` |
  | `BINARY`, `VARBINARY`, `BLOB`, `BIT`, spatial, `VECTOR` (MySQL 9: packed 32-bit floats) | `bytes` | `Vec<u8>` | `Uint8Array` |
  | `JSON` (MySQL; MariaDB's is `LONGTEXT`) | `json` | `String` | `string` |
  | `DATE` | `date`, `2026-11-14` | `String` | `string` |
  | `TIME` (a duration) | `time`, `-838:59:59` | `String` | `string` |
  | `DATETIME`, `TIMESTAMP` | `datetime`, `2026-11-14T13:05:00.25` | `String` | `string` |

  Each session's time zone is UTC (`time_zone = '+00:00'`), so a
  `TIMESTAMP` reads and binds in UTC. A date, time or JSON parameter
  travels as text and the server converts it to the column's type.
- Limits per call are PostgreSQL's: 10,000 rows and 8 MiB of answer (or
  the binding's lower caps), 4 MiB of request, 100 statements in a batch,
  65,535 parameters per statement, and a timeout of 5 s by default, never
  past the event's own deadline.

## Failover

With several hosts, a binding connects to one that takes writes: each new
session is judged at its handshake by `@@global.read_only` and, on MySQL,
`@@global.super_read_only`. A server with either on (a replica, a demoted
primary) is closed and the next host tried; the host last seen taking
writes is tried first. With none taking writes, the call answers
`unavailable` and nothing of it was sent.

After a failover, without a restart:

- a call in flight on the old primary when it stops answers
  `unknown-outcome` (a byte had left: it may have run); one that had sent
  nothing answers `unavailable`;
- a write the old primary refuses because it turned read-only (error
  1290, or 1836 on MariaDB) is answered as that error: nothing of it was
  done. Its session is closed, with every other idle session to that
  host, and the next connection goes through the hosts again. This
  includes a refusal within a batch. Even a read skips idle sessions
  on the demoted host.
- idle sessions to a server that stopped are closed when next taken.

A binding of one host keeps any server that answers. Only `read_only` and
`super_read_only` are read: a server a tool moved writes away from
without setting them is still taken for writes. Set `super_read_only` on
replicas and on a demoted primary (MySQL's own failover tools do).

### A read-only binding

`read-only = true`:

- `exec` and `batch` are refused with `not-allowed` before anything is
  sent, and before a connection is opened;
- every session is `SET SESSION TRANSACTION READ ONLY`, so a write slipped
  into a `query` is refused by the server (error 1792);
- with several hosts it prefers a server that takes no writes, and takes
  one that does only when none answers.

## The failure model

As for [PostgreSQL](connect-postgres.md#the-failure-model): the write is
outside WasmKeep's durability, an event can run again, and every external
write must be safe to run twice. The error table is the same, with
`sql` carrying the MySQL error number (`code`, `1062` for a duplicate
key) beside the SQLSTATE (`23000`).

Give each request a unique key. In [`examples/mysql`](../examples/mysql),
when `INSERT IGNORE` changes no rows, the actor looks up the saved order.

```sql
SELECT id, idempotency_key, customer, item FROM orders WHERE idempotency_key = ?
```

Compare the key, customer and item exactly in the application. A MySQL
index can treat keys that differ in case as equal. Return the stored id
only for a match. Answer `409` for different work and report an error
if the row is missing. Validate lengths before using `INSERT IGNORE`
because it can truncate values.

As with PostgreSQL, the server's own error text never reaches the
guest: `sql` carries the error number, the SQLSTATE (`HY000` when the
server's is not five characters of `0-9` and `A-Z`) and the node's text
(`duplicate key (integrity constraint violation); the server's text is
in the node's log`). The server's message, which names the user and the
client's host and can quote row values, goes to the node's log at
`info`, with the same escaping, password replacement (each whole
occurrence of a password at least eight bytes long, before the text is
cut), 4,096-byte cut and rate as
PostgreSQL's ([errors](connect-postgres.md#what-an-error-tells-you)).
Match on `code` and `sqlstate`.

**A timeout** closes the session and ends its statement with `KILL QUERY`
on a second connection to the same checked address, with the same login
and TLS. That connection counts against the node's sockets, and the slot
stays `closing` until the kill is answered or the server-side timeout
(below) has passed. On MySQL that timeout bounds only a `SELECT`, so for a
write whose kill could not be sent the `closing` window is accounting,
not a promise that the statement ended. A call given up on while its
statement was still being prepared (a prepare can wait on a lock) is
ended the same way, and answers `timeout`. A connection that breaks at
the prepare (most often an idle session the server had closed) ran
nothing of the statement and answers `unavailable`, safe to retry; one
that breaks once the execution left answers `unknown-outcome`. A batch
cut before its `COMMIT` is rolled back by the server when the session
closes; one whose `COMMIT` left and got no answer before the call's
timeout answers `unknown-outcome`: it may have been kept. `KILL
QUERY` names the session by the id `CONNECTION_ID()` answered when it
opened, in the round trip of its settings (the handshake's id is a
32-bit field). The answer is used only when its low 32 bits are the
handshake's id. A server that answers with an error keeps the
handshake's id, with no warning; one that answers another id (a proxy's
own session) keeps the handshake's id too, and the node warns, once per
process. Behind a proxy that shares one address between several servers
`KILL QUERY` can reach another server's session of the same user, so
point a binding at a server, or at a proxy that keeps a client's id to
one server.

## The session and its reset

If time runs out during checkout, the node returns `unavailable`
without sending the statement. Once a statement or batch has a
confirmed answer, a stalled reset closes that session. The caller
keeps the answer, including a confirmed commit.

Before reusing a session after execution the node sends
`COM_RESET_CONNECTION`, then the session's
settings again, in the call's last round trip: user variables, named
locks (`GET_LOCK`), temporary tables, prepared statements and session
variables a statement changed (`SET` is refused, but a procedure can) never
pass from one caller to the next, and an open transaction is rolled back.
What a reset does not undo is the server's: a global variable a
privileged role changed, a table, a grant.

Each session starts with `SET NAMES utf8mb4`, `time_zone = '+00:00'` and a
server-side timeout as a safeguard for a node that is killed or frozen:
`max_execution_time` on MySQL (which bounds only `SELECT`) and
`max_statement_time` on MariaDB (every statement), both the node's event
wall time plus a second.

## Where a connection may go

As for PostgreSQL ([Where a connection may go](connect-postgres.md#where-a-connection-may-go)):
public addresses, and the private ones `--allow-connection` opens; every
address of every host checked when connected to; TLS verified against the
host's name, the built-in roots and `--outbound-ca`, `REQUIRED` and
`VERIFY_CA` treated as `VERIFY_IDENTITY`; plain TCP (`ssl-mode=DISABLED`)
only to an address inside an `--allow-connection` range. With TLS, nothing
but the request to start it is sent before the handshake: a server that
does not offer TLS gets no credentials.

**Authentication.** The node answers `caching_sha2_password` (MySQL 8's
default) and `mysql_native_password` (MariaDB's), and nothing else: a
server that switches to a cleartext password (`mysql_clear_password`), an
old password, or another plugin is refused before anything more is sent,
logged as `auth` (a server whose greeting names another method first gets
a `mysql_native_password` answer, which proves the password without
sending it). `caching_sha2_password`'s full exchange sends the password, so the
node sends it only over TLS. Over plain TCP a user logs in only when the
server's cache already holds it (its fast path); the first login after
the server starts, or after the user's password changed, needs the full
exchange, and is refused with a log line saying so. No RSA key exchange.
Either use TLS, or let one login over TLS (the `mysql` client with
`--ssl-mode=REQUIRED`) fill the cache after each start, or give the
binding's user `mysql_native_password` where the server allows it.

## The database user

Give each binding a user of its own, with only the rights its classes
need, and a connection limit from the pool: above nodes x `pool`, with a
few more per node for the `KILL QUERY` connections. A call the node gives
up on is ended by `KILL QUERY` on a second connection, logged in as this
user, while the first one closes; its slot counts once against `pool`
but the server counts both until the kill is answered
([connections](connections.md#pools)):

```sql
CREATE USER 'shop_orders'@'10.0.%' IDENTIFIED BY '...' WITH MAX_USER_CONNECTIONS 40;
GRANT SELECT, INSERT, UPDATE ON shop.orders TO 'shop_orders'@'10.0.%';
```

- **No `CONNECTION_ADMIN`, `SUPER` or `PROCESS`**: a user can end its own
  other sessions with `KILL`, from a procedure, which turns other calls of
  the binding into `unknown-outcome`; `CONNECTION_ADMIN` and `SUPER` also
  write past `read_only`.
- No `FILE`, and no `CREATE ROUTINE` unless its classes need it.

## When the server is down

The binding's circuit breaker works as
[PostgreSQL's](connect-postgres.md#when-the-server-is-down): after 5
failures in a row to reach the server (a failed connect, or a call sent
that heard nothing back for a second before it timed out) it answers
`unavailable("breaker open")` at once for 1 s, then lets one call through;
the pause doubles up to 5 s while that call fails, and any answer closes
it. A new connection to another host than the last is counted in `wasmkeep_connect_failovers_total{change="primary"}`; a MySQL error is `error="sql"` in `wasmkeep_connect_errors_total`. Errors the server answers, refusals by the node and
`unknown-outcome` never count.

## Pool sizing, rotating the URL, watching it

As for PostgreSQL: [Pool sizing](connect-postgres.md#pool-sizing),
[Rotating the URL](connect-postgres.md#rotating-the-url) and
[Watching it](connect-postgres.md#watching-it), with `kind="mysql"` on the
call metrics. A `closing` slot waits for its `KILL QUERY` instead of a
cancel.
