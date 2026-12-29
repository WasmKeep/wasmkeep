# PostgreSQL through a connection

An app reaches an external PostgreSQL through a **connection**: a binding
the app declares by name, whose URL (host, user, password, database) is a
secret only the node reads. Actors and the front call `query`, `exec` and
`batch` on the binding, or `begin` a transaction across calls; the node keeps a pool of connections, checks where
they may go, and resets each one before the next caller. The design is
[ADR 0032](adr/0032-external-databases-and-brokers.md); this page is how
to use it, and what it does and does not promise.

Examples: [`examples/pg`](../examples/pg) (Rust) and
[`examples/ts-pg`](../examples/ts-pg) (TypeScript), the same app with the
same answers. Redis and Valkey have [a page of their own](connect-redis.md),
and so do [MySQL and MariaDB](connect-mysql.md) and [NATS](connect-nats.md).

## Declare the binding, set its URL

In the [project file](project-file.md):

```toml
[connections.main]
kind = "postgres"
classes = ["orders", "_front"]  # who may call it; "_front" is the front
pool = 5                        # connections per node (default 5)
max-rows = 10000                # optional, at most the default
max-bytes = 8388608             # optional, at most the default (8 MiB)
read-only = false               # optional: see "A read-only binding"
pooler = "transaction"          # optional: see "Through PgBouncer"
transaction-timeout-ms = 5000   # optional: see "Transactions across calls"
```

For how `pool` adds up across nodes and what a call does when none is free, see [Connections: many actors, one database](connections.md).

A binding name is `[a-z][a-z0-9_]{0,31}`; an app has at most 8. A class
not listed gets `not-allowed` on every call. The file holds no host and
no password, so staging and production use the same file with different
URLs. The URL is a secret of the binding's name, in its own scope:

```bash
wasmkeep secrets set --bucket s3://b/prod --app acme/shop --key k --connection main < url
wasmkeep secrets unset --bucket s3://b/prod --app acme/shop --key k --connection main
```

`env.get` never returns it, in any class or the front, and it is in no
log line, metric, trace or error. A server's error text is logged
([errors](#what-an-error-tells-you)), and a password of 8 bytes or more
that it quotes verbatim is replaced with `<password>` first, each whole
occurrence, before the text is cut for the log. A shorter
password is not: the marker would confirm a guess to anyone who can make
the server quote it and read the log. Give a binding a long, random
password; the user, host or database the text names are not replaced. The URL is
`postgres://` (or `postgresql://`) followed by `user:password@host:port/database`
(the port optional), with only these
parameters: `sslmode` (`disable`, `require`, `verify-ca`, `verify-full`),
`application_name` and `connect_timeout`. Anything else (a Unix socket,
`options`, `target_session_attrs`, client certificates) is refused when
the secret is set, naming the binding and the reason, never a part of the
URL.

The URL may list up to eight hosts, separated by commas, each
with its own port (5432 when it gives none):
`user:password@db1:5432,db2:6432` in place of `user:password@host:port`. An empty
entry, or the same host and port twice, is refused. A new connection
goes to the host of the list that takes writes (see
[Failover](#failover)), or to a standby for a `read-only` binding; each
host's addresses are checked against `--allow-connection` before anything
connects to them, as for one host, and TLS is verified against the name
of the host connected to.

A node without the app's secrets takes the URL from a file:
`wasmkeep serve --connection main=FILE` (the file readable by the
server's user only, `0600`, or another user's (root's) with the
server's group, `0640`:
otherwise the node refuses to start, as it does for an `--env` file; a secret mounted by Kubernetes or
Docker Swarm needs [its mode set](deploy/where-to-run.md#secret-files-in-a-container)), and `wasmkeep dev` from the
`[dev] connections` file, judged the same way
(`main=postgres://...` lines, kept out of version control; a deploy is
refused when that file sits inside the `[assets]` directory, under any
name, or is a class's configuration file). A node's value wins over the
sealed one.

### Failover

With several hosts, a binding connects to the one that takes writes, as
libpq's `target_session_attrs=read-write`: each new session is judged at
its handshake, from the `in_hot_standby` and
`default_transaction_read_only` that PostgreSQL 14 and later report as it
starts, or else from one query (`pg_is_in_recovery()` and
`transaction_read_only`). An invalid role flag fails the handshake.
A standby, or a primary with
`default_transaction_read_only = on`, is closed and the next host tried.
The host last seen taking writes is tried first. With no host taking
writes, the call answers `unavailable` and nothing of it was sent; the
binding then waits before its next attempt as after any failed connect
(100 ms doubling to 10 s).

After a failover, without a restart:

- a call in flight on the old primary when it stops answers
  `unknown-outcome` (a byte of it had left: it may have run), and the
  connection is closed; a call that had sent nothing answers
  `unavailable`;
- the idle connections to the stopped server are closed when they are
  next taken; a new connection goes through the hosts again and reaches
  the promoted standby once it takes writes;
- a connection whose server stopped taking writes while it stayed up (a
  write refused with SQLSTATE 25006, `read only sql transaction`, or the
  status the server reports after a reload) is closed, with every other
  idle connection to that host, and the binding's writes go to the host
  that takes them. This also applies when a batch fails and the node
  discards its session. The next query skips other idle sessions on the
  demoted host. The call that met the 25006 gets that error: the
  server refused the write, so nothing of it was done. Retry it.

A binding of one host keeps any server that answers
(point it at a standby for reads if you wish); a connection of it that
meets a 25006 on a write is closed, so a name that moves to the new
primary is followed.

The node never sends a statement twice, failover or not. A write the old
primary acknowledged before it stopped is the database's to keep: with
asynchronous replication it may be missing from the promoted standby
(`synchronous_commit` and `synchronous_standby_names` are how PostgreSQL
promises it is not).

### A read-only binding

`read-only = true` makes a binding for reads:

- `exec` and `batch` on it are refused with `not-allowed` before anything
  is sent, and before a connection is opened;
- every `query` runs in a read-only transaction (the session opens with
  `default_transaction_read_only = on`, and each call's transaction is set
  read-only in the same round trip), so a write slipped into a `query`
  (`INSERT ... RETURNING`, a function that writes) is refused by the
  server with SQLSTATE 25006, on a primary as on a standby;
- with several hosts it prefers a standby: the hosts are tried for one
  first, and a primary serves only when no standby answers.

Reads on a standby can be behind the primary: a row just written through
another binding may not be there yet.

### Through PgBouncer

`pooler = "transaction"` is for a URL that reaches PgBouncer (or a
pooler like it) in transaction mode, which lends a server session to a
client for one transaction at a time:

- statements are sent unnamed (the connector never names one, pooler or
  not);
- no `DISCARD ALL` after a call: the next call may be on another server
  session anyway;
- the session starts with only the parameters PgBouncer passes
  (`client_encoding`, `DateStyle`, `TimeZone`, `application_name`); the
  others are left out rather than refused by the pooler;
- a statement given up on is cancelled through the pooler before the
  connection to it is closed;
- a [transaction across calls](#transactions-across-calls) keeps one
  server session from its `BEGIN` to its end, as such a pooler lends one
  per transaction. A committed one gives its connection back to the pool;
  a rolled-back one closes it rather than reuse it without a reset.

What is lost, against a direct connection:

- **The reset between callers.** What a call leaves in the server session
  (`set_config(..., false)`, a session advisory lock, a temporary table)
  can reach the next client of that server session, whichever app or
  actor it is. Give such a binding a database role that cannot change
  what matters to others, or reset it yourself inside a `batch`
  (`SET LOCAL`, `pg_advisory_xact_lock`, which end with the transaction).
- **The startup settings.** `statement_timeout` and
  `idle_in_transaction_session_timeout` are not set by the node: set them
  on the role (below), or per statement with `SET LOCAL` inside a
  `batch`. `IntervalStyle`, `extra_float_digits` and `bytea_output` are
  the server's: keep their defaults (`postgres`, 1 and `hex` since
  PostgreSQL 12) for the values to read as the [value cases](#call-it)
  say; a text the node cannot read as its case arrives as `other`.
- **The read-only session.** A `read-only` binding through a pooler sets
  each call's transaction read-only, not the session.
- **Failover through the pooler.** With several hosts the role of each
  is always asked with one query, since the statuses a pooler reports are
  its own. A pooler in front of several servers is the pooler's to
  route.

**The pooler's own errors.** A pooler answers some failures itself:
PgBouncer sends SQLSTATE `08P01` with a text of its own ("server conn
crashed?", "server login has been failing", "query_wait_timeout") and
closes the connection. Such an error is not the statement's answer: a
call that gets it after a byte of it left answers `unknown-outcome`, as
the same cut answers on a direct connection, with the node's own text
(the pooler's is not passed on). For a `batch` cut before its `COMMIT`
was sent, that text says the server rolls the batch back, and nothing of
it is kept; a single `query` or `exec`, or a `COMMIT`, may have been
kept. An error after which the session stays open (the server's
`ReadyForQuery` follows it) is the call's `sql` error, whatever its
SQLSTATE.

## Call it

Rust ([`wasmkeep_sdk::pg`](../crates/wasmkeep-sdk/README.md#postgresql)):

```rust
use wasmkeep_sdk::pg::{self, params};

let rows = pg::query("main", "SELECT id, total FROM orders WHERE customer = $1", &params![customer])?;
let changed = pg::exec("main", "DELETE FROM carts WHERE customer = $1", &params![customer])?;
let outcomes = pg::batch("main", &[
    pg::exec_stmt("INSERT INTO orders (key, customer) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING", &params![key, customer]),
    pg::query_stmt("SELECT customer FROM orders WHERE key = $1", &params![key]),
])?;
```

TypeScript ([`@wasmkeep/sdk/pg`](../sdks/typescript/README.md#postgresql)):

```ts
import * as pg from "@wasmkeep/sdk/pg";

const rows = pg.query("main", "SELECT id, total FROM orders WHERE customer = $1", [customer]);
pg.exec("main", "DELETE FROM carts WHERE customer = $1", [customer]);
pg.batch("main", [
  pg.execStmt("INSERT INTO orders (key, customer) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING", [key, customer]),
  pg.queryStmt("SELECT customer FROM orders WHERE key = $1", [key]),
]);
```

Python (`wasmkeep.pg`, imported by its name):

```python
from wasmkeep import pg

rows = pg.query("main", "SELECT id, total FROM orders WHERE customer = $1", [customer])
pg.exec("main", "DELETE FROM carts WHERE customer = $1", [customer])
pg.batch("main", [
    pg.exec_stmt("INSERT INTO orders (key, customer) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING", [key, customer]),
    pg.query_stmt("SELECT customer FROM orders WHERE key = $1", [key]),
])
```

Go (the package `sdks/go/pg`):

```go
rows, err := pg.Query("main", "SELECT id, total FROM orders WHERE customer = $1", customer)
_, err = pg.Exec("main", "DELETE FROM carts WHERE customer = $1", customer)
outcomes, err := pg.Batch("main",
	pg.ExecStmt("INSERT INTO orders (key, customer) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING", key, customer),
	pg.QueryStmt("SELECT customer FROM orders WHERE key = $1", key))
```

C (`wasmkeep_connect.c` in the build):

```c
wk_pg_rows rows;
if (!wk_pg_query(&rows, "main", "SELECT id, total FROM orders WHERE customer = $1", wk_pg_text(customer)))
  return wk_reply(503, "%s\n", wk_error());
wk_pg_rows_free(&rows);
int64_t changed = wk_pg_exec("main", "DELETE FROM carts WHERE customer = $1", wk_pg_text(customer));
```

Zig (`wk.pg`, with the C SDK's `wasmkeep_connect.c` in the build):

```zig
var rows = try wk.pg.query("main", "SELECT id, total FROM orders WHERE customer = $1", .{customer}, .{});
defer rows.deinit();
_ = try wk.pg.exec("main", "DELETE FROM carts WHERE customer = $1", .{customer}, .{});
```

One contract test asks every SDK the same questions of a real PostgreSQL,
and holds each answer against Rust's: values, error kinds and texts.

- `query` and `exec` run one statement in its own transaction; `batch`
  runs up to 100 in one transaction, in order, with no code between them:
  all kept, or none. For code between the statements, see
  [Transactions across calls](#transactions-across-calls).
- Every value is bound as a parameter (`$1`). SQL comes from your code,
  never from a request.
- A statement that controls the transaction or the session (`BEGIN`,
  `COMMIT`, `SET`, `LISTEN`, ...) is refused before anything is sent.
  `SET LOCAL` inside a batch works and ends with it.
- Values: integers keep their width, `numeric` travels as exact text,
  `timestamptz` as microseconds since the epoch, `bytea` as bytes, and a
  type with no case of its own as text (`$1::inet` casts a text
  parameter). Each SDK's README has the table.
- Limits per call: 10,000 rows and 8 MiB of answer (or the binding's
  lower `max-rows` and `max-bytes`), 4 MiB of request, 100 statements in a
  batch, and a timeout of 5 s by default (`timeout-ms` in the call's
  options), never past the event's own deadline. The server's errors
  count toward the bytes of answer: an error past what is left cannot be
  read, so whether the session lived through it is unknown, and the call
  answers `unknown-outcome` (a `batch` cut so before its `COMMIT` was
  sent is rolled back). A `timeout-ms` of 0 or
  a deadline already past answers `timeout` without sending anything (the
  SDKs still count it an unknown outcome: they cannot tell it apart).
  If time runs out during checkout, the node returns `unavailable`
  without sending the statement. Once a statement or batch has a
  confirmed answer, a stalled `DISCARD ALL` closes the connection
  and the caller keeps the answer, including a confirmed commit. SQL
  with a NUL byte is refused before anything is sent.
- The 4 MiB of request counts each parameter as at least 8 bytes (16 for
  one without text or bytes) plus its text or bytes, so a request under
  it is also under the host's 32 MiB bound on one call as copied out of
  the guest; past either, `too-large`, nothing sent. A request so far
  past them that the copy alone passes the host's 36 MiB limit on any
  host call (about 900,000 empty parameters) traps the event instead, as
  any oversized host call does.

## Transactions across calls

When the statements of a transaction need code between them (read, decide,
write), `begin` lends one pooled connection to the event, and the
transaction's statements run on it until `commit` or `rollback`:

```rust
use wasmkeep_sdk::pg::{self, params};

let tx = pg::begin("main")?;
let rows = tx.query("SELECT stock FROM items WHERE id = $1 FOR UPDATE", &params![item])?;
// ... decide ...
tx.exec("UPDATE items SET stock = stock - 1 WHERE id = $1", &params![item])?;
tx.commit()?; // dropped instead, it is rolled back
```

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

In Python it is `pg_transactions.begin("main")`, a `with` block that rolls
back unless `tx.commit()` ran; in Go `pg.Begin("main")` and
`defer tx.Close()`; in C `wk_pg_begin` and `wk_pg_close`; in Zig
`wk.pg.begin("main", .{})` and `defer tx.deinit()`.

What the node holds to, whatever the code does:

- **One open transaction per event**, across bindings: a second `begin`
  is `not-allowed`. While it is open, `query`, `exec` and `batch` on its
  binding are `not-allowed` too (they would wait for a connection while the
  event holds one: run the statement in the transaction); on another
  binding they run.
- **A time limit**: 5 s from `begin` by default, `transaction-timeout-ms`
  on the binding (1 to 10,000), and never past the event's deadline.
  Waiting for a connection and its handshake counts against that time.
  If it runs out during acquisition, `begin` returns `unavailable`
  without sending `BEGIN`. For an open transaction the node's timer
  rolls it back and gives the connection back,
  whatever the event is doing (waiting on another actor, outbound HTTP, or
  running code), and every later call on it answers `timeout`. A statement
  still running then is cancelled; the `ROLLBACK` itself is given a second
  before the connection is closed instead. Should the node stop, the
  server bounds each statement and each stretch idle in the transaction to
  what was left of its life and a second (`statement_timeout` and
  `idle_in_transaction_session_timeout`, for the transaction alone); its
  whole life is the node's to bound.
- **Rolled back** when the handle is dropped, and when the event ends or
  traps with it open. A handle kept past its event (in a global) answers
  `not-allowed`: no event ever sees another's transaction, and no other
  actor or app can reach its connection. When the app's connections are
  closed (the app is deleted, or the node stops), an open transaction is
  rolled back at once, not at its timeout: a statement running in it is
  cancelled and answers `unknown-outcome` (nothing of the transaction is
  kept), and its handle answers `not-allowed` from then on. A new URL
  ([rotating the URL](#rotating-the-url)) or a deploy without the binding
  does not end it: it runs on its connection, to the old server, until
  its `commit`, its `rollback` or its time limit (at most 10 s, and the
  `ROLLBACK`'s second), and only then is that connection closed.
- **`commit` reports what happened**: ok only on the server's own
  `COMMIT`; a `sql` error (a deferred constraint, or a transaction a
  statement's error had aborted: the server rolls those back) means
  nothing was kept; a `COMMIT` whose answer is lost, or not read in time,
  is `unknown-outcome`: it may have been kept. As for a single `exec`, a
  transaction that may be retried after an unknown outcome must be keyed.
- **A statement that fails** with a `sql` error aborts the transaction on
  the server: its later statements are refused there, and `commit` keeps
  nothing. One whose connection breaks, or whose answer passes a cap,
  closes the connection: the transaction is rolled back, and said so
  (`unknown-outcome` or `too-large`; nothing was kept). A request that
  passes a limit itself (its size, its parameters) is refused before it
  is sent: that statement is `too-large`, and the transaction stays open,
  with everything it did so far.
- **Refused on a `read-only` binding**, before a connection is opened.
- **The statements a call refuses are refused here too** (`BEGIN`,
  `COMMIT`, `SAVEPOINT`, `SET`, ...), but `SET LOCAL`, which ends with the
  transaction.
- **One call at a time** on a transaction.
- **The connection comes back clean**: after `COMMIT` or `ROLLBACK`, the
  node resets it with `DISCARD ALL` before it serves anyone else; through
  a pooler in transaction mode a rolled-back one is closed instead.

A transaction holds its connection, and its row locks, for as long as the
code between its statements takes. Keep calls to other actors and outbound
HTTP out of it: another actor waiting on one of its locks waits until it
ends or times out. Use `batch` when the statements need no code between
them: it holds the connection only for the time the server takes.

Pool: a lent connection counts against the binding's `pool` and its
class's share like any call's, and a binding lends at most `pool - 1` at
once (its one connection, for a pool of 1), so with a pool of 2 or more
calls outside transactions keep one (within their class's share, when
several classes share the binding). An event that holds a transaction and
calls another actor that needs the same binding may still make that actor
wait, at most 1 s, and answer `pool busy`. A `begin` past that waits like a call (at most 1 s) and
answers `unavailable("pool busy")`.

## The failure model

A write to PostgreSQL is outside WasmKeep's durability: it is durable when
PostgreSQL says so, it is not part of the actor's SQLite transaction, it
is not undone when the actor's event fails, and it is not replicated or
restored with the bucket. Nothing makes an actor's SQLite write and an
external write happen together: either can land without the other.

### At least once

An event can run again: a client retries a `503` that may have run, an
alarm is retried until it succeeds, a workflow step is retried, and after
a node dies its actor's event may run again on another node. Its external
writes then happen again. And a node that lost its hold on an actor can
still be running an event that writes, while the actor already runs
elsewhere: there is no fencing. So **every external write must be safe to
run twice.**

### What an error tells you

| Error | What it means | Run it again? |
| --- | --- | --- |
| `sql` (a SQLSTATE: `23505` is a unique violation) | The server answered an error; its transaction rolled back, nothing kept | After fixing the cause |
| `not-allowed` | No such binding, the class is not listed, no URL, or a refused statement; nothing sent | No |
| `unavailable` | No byte of the call can have reached the server: `pool busy`, `breaker open`, `node busy`, `not held` (this node no longer holds the actor), or the connect failed | Yes, it cannot run twice |
| `timeout` | The deadline passed after the call was sent: what it changes may have been kept, and may still be | Only if keyed |
| `unknown-outcome` | The connection broke once a byte may have left, or the server or a pooler ended the session with an error ([the pooler's own errors](#through-pgbouncer)): what it changes may have been kept | Only if keyed |
| `too-large` | The request or the answer passed a limit. A request over a limit is not sent; after `batch`, nothing is kept; after `query` or `exec`, the statement ran and what it changed may have been kept | Only if keyed |

A `sql` error carries the server's SQLSTATE (and, in a batch, the failed
statement's index), with a text of the node's own that names it:
`unique violation (integrity constraint violation); the server's text is
in the node's log`. Its `detail` is always empty. The server's own
message and detail, which a compromised server could fill with the
binding's credentials, never reach the guest: they go to the node's log
at `info`, one line per error, with the app, the binding and the
SQLSTATE, the text escaped as guest output is and cut at 4,096 bytes
once escaped, the binding's password (8 bytes or more) replaced with
`<password>`: each whole occurrence, before the text is cut, so a
password across the cut is replaced whole and a text that ends with
only a start of it keeps that start as written. A
guest chooses much of that text (`SELECT '...'::int`), so these lines
have their own rate: 50 a second per app (bursts of 100) and 1,000 for
the process; past it they are dropped, and the next line logged is a
warning with how many were. They can quote row values and the user, and
a server that reflected other credentials would put them there: the log
is the operator's. Match on `sqlstate`, never on the
text. An SQLSTATE that is not five characters of `0-9` and `A-Z` is
given as `XX000`.

The SDKs answer the two questions directly: Rust's
`Error::is_safe_to_retry()` and `is_unknown_outcome()`, TypeScript's
`err.safeToRetry` and `err.unknownOutcome`, and the same two by each other
SDK's spelling. The host never sends a
statement twice on its own; a retry is always the code's decision. The
connection error's text is one fixed message whatever the cause (refused
by policy, TLS, authentication): the cause goes to the operator's log and
to `wasmkeep_connect_connects_total`, not to the guest.

A statement whose rows must not be lost with its write (an
`INSERT ... RETURNING` whose answer could pass a limit) goes in a `batch`
of one: then an answer over a limit rolls the write back.

### How to key a write

Give the write a key and let the database refuse a second copy:

```sql
INSERT INTO orders (key, customer, item) VALUES ($1, $2, $3)
ON CONFLICT (key) DO NOTHING
```

- **The key comes from the caller's request** (an `Idempotency-Key`
  header, an order id the client chose, a workflow's `step_keyed` key),
  or is generated randomly and stored with the intent before the send.
  Never derive it from a counter in the actor's database: after a restore,
  or an accepted loss in a `peer-held` class, the counter goes back and
  hands the same number to a different write, which `DO NOTHING` then
  silently drops.
- **Every statement must be keyed, not only the insert.** A batch of a
  keyed insert and `UPDATE customers SET orders = orders + 1` counts the
  order again on every retry. Make the second statement depend on the
  first, in one statement:

  ```sql
  WITH new AS (
      INSERT INTO orders (key, customer, item) VALUES ($1, $2, $3)
      ON CONFLICT (key) DO NOTHING
      RETURNING customer
  )
  INSERT INTO customers (customer, orders) SELECT customer, 1 FROM new
  ON CONFLICT (customer) DO UPDATE SET orders = customers.orders + 1
  ```

  `exec` answers 1 when the order is new and 0 when the key was seen.
  On zero, read the saved customer and item by key. Confirm a retry only
  if both match. Return `409` for a different order. `examples/pg` checks
  both in the same batch, retries once inside the event after an unknown
  outcome, and answers a `503` with `Retry-After` when the outcome
  stays unknown, so the client resends with the same key.
- **Keep keys** at least as long as the oldest backup you may restore.
- **Where the database must decide** (a write that must not happen after
  another node took over), compare a version column in the `UPDATE`, or
  write only rows the actor owns with the key of the event.

For a write that must follow the actor's own state: record the intent,
with its key, in the actor's SQLite with `exec-durable` in the event that
decides it (followed by `storage.flush` in a `peer-held` class, so the
intent is in the bucket before the send); send it from `on-alarm`, keyed;
mark it sent. A failure anywhere repeats a keyed send and never loses one.

### What a kill inside a batch leaves

The whole batch, or nothing of it. The node sends `BEGIN`, the
statements and a sync, reads every outcome within the limits, and only
then sends `COMMIT`. An event stopped inside the batch (its wall time, a
lost lease, a trap) and a node killed outright close the connection
before `COMMIT`, and PostgreSQL rolls the transaction back; the node also
sends a cancel. Only a `COMMIT` already sent can be kept, and then all of
it: the caller that never saw the answer, lost or not read before the
call's timeout, gets `unknown-outcome` saying the batch may have been
kept (or the event never finished), and the keyed rerun lands once.

### Reads

Reads can be stale relative to the actor's own state: the actor's SQLite
and PostgreSQL are two systems, with no snapshot across them. A read on
one connection does not see a write still in flight on another.

## Where a connection may go

A connection reaches public addresses, and the private ones the operator
opens with `--allow-connection RANGE[:PORT]` on `serve` (or
`allow-connection` in an app's table of a
[node file](reference/node-file.md)):

```bash
wasmkeep serve ... --allow-connection 10.0.0.5:5432        # one database
wasmkeep serve ... --allow-connection '[fd00::/8]:5432'     # a range, one port
```

- **It is a list of its own.** `--allow-outbound` (outbound HTTP) is not
  consulted: opening the database's subnet to connections does not open
  it to guests' HTTP requests, and an HTTP range does not open a binding.
- The node resolves the name itself and checks the address it actually
  connects to, on every connect and reconnect, so a name that later points
  at the node's metadata endpoint, another node or a mail relay is
  refused. Loopback and private ranges stay closed unless a range opens
  them; `wasmkeep dev` opens the loopback.
- The blocked ports of outbound HTTP apply to connections too
  (`--allow-outbound-port` lifts one); PostgreSQL's port is not on the
  list.
- **TLS is verified** against the URL's host name, the built-in roots and
  `--outbound-ca`. `sslmode=require` and `verify-ca` are treated as
  `verify-full`. Plain TCP (`sslmode=disable`) is accepted only to an
  address inside an `--allow-connection` range, and then the node answers
  only SCRAM-SHA-256: a server asking for a cleartext or MD5 password over
  plain TCP is refused, so the password never goes to whatever answers at
  that address.

Whoever can set the app's secrets can point a binding anywhere these
rules allow; whoever can deploy it can use it from any listed class.

### Rotating the URL

The whole URL is the secret, so a password rotation and a move to another
host are the same operation:

1. Create the new role or password; keep the old one valid.
2. `wasmkeep secrets set --connection main` with the new URL. Each node
   follows within a few seconds: it builds a new pool, the old one takes
   no new call, closes its idle connections, finishes the calls it is
   running and closes. A transaction across calls the old pool lent runs
   on there until it ends, within its `transaction-timeout-ms` (at most
   10 s) and a second for its rollback. Until then both pools are open.
3. Wait until every node connects with the new URL
   (`wasmkeep_connect_connects_total{outcome="ok"}` growing on each node,
   and no `auth` failures; a node opens connections on its first call
   after the change), then revoke the old credential.

A URL from a `--connection` file changes only when the node restarts. A
node that cannot read the bucket keeps the URL it has. A restore that
brings back the app's secrets brings back the URL of that time.

## The database role

Give each binding a role of its own, with only the rights its classes
need:

```sql
CREATE ROLE shop_orders LOGIN PASSWORD '...' CONNECTION LIMIT 40;
GRANT SELECT, INSERT, UPDATE ON orders, customers TO shop_orders;
```

- **No `pg_signal_backend`**, and no superuser: a role can end its own
  other sessions with `pg_terminate_backend`, which turns other calls of
  the same binding into `unknown-outcome`.
- **What `DISCARD ALL` does not reset.** After every call the node sends
  `DISCARD ALL`, which resets what PostgreSQL's own session holds
  (settings back to their defaults, temporary tables, prepared statements,
  cached plans, advisory locks, `LISTEN`), so none of that passes from one
  caller to the next. It does not reset:
  - **what an extension keeps for the session**: a named `dblink`
    connection, `postgres_fdw`'s cached remote connections, the session
    globals of a procedural language (PL/Python's `SD` and `GD`, PL/Perl's
    `%_SHARED`);
  - **a library loaded with `LOAD`**, which stays loaded until the
    connection closes (the node does not refuse `LOAD`; a role that is not
    a superuser can load only from `$libdir/plugins`);
  - **the role's own defaults**, `ALTER ROLE ... SET` (and
    `ALTER DATABASE ... SET`): they are what `DISCARD ALL` returns to, and
    a role may change its own (`ALTER ROLE CURRENT_USER SET work_mem =
    ...`) for every later session of the binding. The node's startup
    timeouts (below) are startup parameters, which take precedence over
    them.

  Whatever survives would pass from one actor to another. Do not install
  such extensions or languages in the binding's database, or take away
  the role's way to call them, and watch `pg_db_role_setting` for the
  role:

  ```sql
  REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA dblink_schema FROM PUBLIC, shop_orders;
  REVOKE USAGE ON FOREIGN SERVER remote FROM shop_orders;
  REVOKE EXECUTE ON FUNCTION cache_in_gd(text) FROM PUBLIC, shop_orders;  -- a PL/Python function
  SELECT setconfig FROM pg_db_role_setting WHERE setrole = 'shop_orders'::regrole;
  ```

  Functions are executable by `PUBLIC` by default, so revoke from
  `PUBLIC` too (and from any role the binding's role is a member of), or
  install the extension in a schema the role cannot use. Privileges on a
  language decide who may create functions in it, not who may call them,
  and an untrusted language (`plpython3u`, `plperlu`) is a superuser's
  alone: what matters is `EXECUTE` on the functions already written in
  it.
- **Rights, and its connection limit.** Grant only the tables and
  operations its classes use, no `CREATE` on schemas it does not need, and
  no role membership that carries more. Set `CONNECTION LIMIT` from the
  pool: above nodes x `pool` (see [Pool sizing](#pool-sizing)), and
  below what the server can take beside its other users.
- A statement can change `statement_timeout` for the rest of its own call
  with `set_config`; the reset undoes it for the next caller.

## Pool sizing

- **Per node:** each node opens at most `pool` connections per binding
  (at most 32, whatever the file asks), on first use, and closes one after
  60 s idle, so a quiet cluster holds none. A binding's pool belongs to
  one app: its actors and its front share it; no other app ever does.
- **Per class:** when a binding lists more than one class (the front
  counts as one), each class holds at most `pool - 1` of them, so one
  class cannot take them all. So a shared binding needs `pool` of 2 or
  more: one with `pool = 1` is refused at deploy, and at the call when the
  node's own limit brings it to 1.
- **Transactions:** a connection lent to a
  [transaction across calls](#transactions-across-calls) counts as in use
  until the transaction ends; a binding lends at most `pool - 1` at once
  (one, for a pool of 1), so its calls outside transactions keep one.
- **Waiting:** a call waits for a connection at most 1 s (or its own
  timeout if shorter), and at most `4 x pool` calls wait per binding;
  past either it fails with `unavailable("pool busy")`, which is safe to
  retry. A new connection is opened under the URL's `connect_timeout`
  (10 s by default): a call whose deadline comes first answers
  `unavailable`, and the connection joins the pool once open. After a
  failed connect the binding waits before the next attempt (100 ms,
  doubling to 10 s), and calls in between fail at once with
  `unavailable`.
- **Sockets:** every pool connection, until it has finished closing,
  holds a socket of one budget per process, taken off the open-files
  limit at start (8 bindings x 32 connections x 2 per app, at most a
  quarter of what the node's reserve leaves). A process that serves many
  apps needs an open-files limit to match.
- **Per process:** at most 256 calls in flight across every binding
  (`unavailable("node busy")` past it), divided equally between the apps
  of a process that serves several.
- **What the database sees:** up to nodes x `pool` connections per
  binding, a URL rotation included; a statement the node gave
  up on can run on after its connection closed, and a partitioned node
  may still hold its connections. **The ceiling is the database's**: set
  the role's `CONNECTION LIMIT` (or a pooler's limit) above
  nodes x `pool`, plus what your own tools need. With
  [`pool-total`](connections.md#a-limit-for-the-whole-cluster-pool-total)
  the nodes hold at most the total together, and every rule above sized
  by `pool` uses the node's claim: set the limit at the total plus one
  node's ceiling, and adding a node changes nothing at the database.
- **How big:** one actor runs one event at a time, so a node needs about
  as many connections as calls it runs at once: calls per second times
  the mean call duration, with headroom for bursts. `wasmkeep_connect_pool_wait_seconds`
  and `unavailable("pool busy")` say the pool is short;
  `wasmkeep_connect_pool_connections{state="idle"}` staying high says it is
  long. A front that calls a connector is reachable without credentials:
  give it an [ingress rate limit](adr/0036-per-node-ingress-rate-limits.md).

Each connection starts with `statement_timeout` and
`idle_in_transaction_session_timeout` set to the node's event wall time
plus a second (31 s by default), as startup parameters, a safeguard for
a node that is killed or frozen. They bound less than they seem to:
`statement_timeout` ends one statement, not the transaction (a batch of
several statements can run longer), and
`idle_in_transaction_session_timeout` measures time idle inside a
transaction, not its whole life; a statement can also change both for the
rest of its own call with `set_config`. The hard ceiling is the role's
`CONNECTION LIMIT` above. Through a pooler that refuses startup parameters (PgBouncer, Neon's,
Supavisor), the connect fails and is logged as `failed`: say
`pooler = "transaction"` on the binding (see
[Through PgBouncer](#through-pgbouncer)), or let the pooler ignore those
parameters (PgBouncer's `ignore_startup_parameters`), and set the two
timeouts on the role instead:

```sql
ALTER ROLE shop_orders SET statement_timeout = '31s';
ALTER ROLE shop_orders SET idle_in_transaction_session_timeout = '31s';
```

## When the server is down

Each binding has a circuit breaker on each node. After **5 failures in a
row** to reach its server, the binding answers `unavailable("breaker open")`
at once, without dialling and without sending, for **1 s**; then one
call goes through. If that call reaches the server, calls flow again; if
not, the pause doubles (2 s, 4 s, up to **5 s**). So a server that
comes back is used again within 5 s at the latest, and a dead one costs
a node one connect per pause instead of one per call.

Only these count as failures: a connect that failed (no host answered,
or none within the connect timeout), and a call sent whose server sent
nothing back for at least a second before the call's own timeout passed
(a call cut by its event's deadline does not count). A call whose own
timeout is shorter than a second never counts, so short
timeouts cannot open the breaker. None of these count: an error the
server answered (`sql`), a refused login or TLS handshake, a refusal by
the connection allowlist, a statement refused before sending, a limit
passed, the pool or the node busy, and a connection that broke after a
byte left (`unknown-outcome`). Any answer from the server closes the
breaker. A [transaction's](#transactions-across-calls) `begin` goes
through the same breaker. A new URL (a [rotation](#rotating-the-url))
starts with a closed breaker.

The answer is the pool's busy signal, `unavailable`, safe to retry: an
actor that answers its caller `503` for it is still the actor's answer,
and the node it runs on is never taken for a failed node. Watch
`wasmkeep_connect_breaker_state` (0 closed, 1 open, 2 half-open) and
`wasmkeep_connect_breaker_trips_total`; each trip is logged once with the
binding and the pause, never the host.

## Watching it

The [metrics](reference/metrics.md) carry the binding's name, never its
URL: `wasmkeep_connect_calls_total{binding,kind,outcome}`,
`wasmkeep_connect_call_seconds`, `wasmkeep_connect_pool_connections{state}`
(`idle`, `in_use`, `closing`: a connection given up on stays counted as
`closing` until its cancel is answered or `statement_timeout` passes),
`wasmkeep_connect_pool_wait_seconds` and
`wasmkeep_connect_connects_total{outcome}` (`ok`, `refused` by the
allowlist, `tls`, `auth`, `failed`). Also per binding:
`wasmkeep_connect_errors_total{error}` (the failure's kind: `sql`,
`unavailable`, `timeout`, ...), `wasmkeep_connect_failovers_total{change}`
(`primary`: a new connection went to another host than the last, as
after a [failover](#failover)), the [breaker](#when-the-server-is-down)'s
state and trips, and for [transactions](#transactions-across-calls)
`wasmkeep_connect_lent_connections` (lent connections, which the pool
counts as `in_use`), `wasmkeep_connect_begin_wait_seconds`,
`wasmkeep_connect_rollback_seconds` (how long each rollback the node sent
took, until its connection was given back or closed: at most about a
second, `ROLLBACK`'s wait)
and `wasmkeep_connect_rollbacks_total{reason}` (`rollback`, `timeout`,
`event_end`, `dropped`, `commit_refused` for a `COMMIT` that rolled back
(refused, or after an earlier error), `broken` for a call on it that broke, timed out or passed a
cap, `closed` for one open when the app's connections were closed). An authentication failure is logged
once per change of cause, naming the binding and the cause, not the host.
A trace's `connect` span carries the binding, the kind and the outcome,
never SQL or a parameter.
