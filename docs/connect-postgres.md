# PostgreSQL through a connection

An app reaches an external PostgreSQL through a **connection**: a binding
the app declares by name, whose URL (host, user, password, database) is a
secret only the node reads. Actors and the front call `query`, `exec` and
`batch` on the binding; the node keeps a pool of connections, checks where
they may go, and resets each one before the next caller. The design is
[ADR 0032](adr/0032-external-databases-and-brokers.md); this page is how
to use it, and what it does and does not promise.

Examples: [`examples/pg`](../examples/pg) (Rust) and
[`examples/ts-pg`](../examples/ts-pg) (TypeScript), the same app with the
same answers. Redis and Valkey have [a page of their own](connect-redis.md).

## Declare the binding, set its URL

In the [project file](project-file.md):

```toml
[connections.main]
kind = "postgres"
classes = ["orders", "_front"]  # who may call it; "_front" is the front
pool = 5                        # connections per node (default 5)
max-rows = 10000                # optional, at most the default
max-bytes = 8388608             # optional, at most the default (8 MiB)
```

A binding name is `[a-z][a-z0-9_]{0,31}`; an app has at most 8. A class
not listed gets `not-allowed` on every call. The file holds no host and
no password, so staging and production use the same file with different
URLs. The URL is a secret of the binding's name, in its own scope:

```bash
wasmkeep secrets set --bucket s3://b/prod --app acme/shop --key k --connection main < url
wasmkeep secrets unset --bucket s3://b/prod --app acme/shop --key k --connection main
```

`env.get` never returns it, in any class or the front, and it is in no
log line, metric, trace or error. The URL is
`postgres://` (or `postgresql://`) followed by `user:password@host:port/database`
(the port optional), with only these
parameters: `sslmode` (`disable`, `require`, `verify-ca`, `verify-full`),
`application_name` and `connect_timeout`. Anything else (a Unix socket,
`options`, `target_session_attrs`, client certificates) is refused when
the secret is set, naming the binding and the reason, never a part of the
URL.

From 0.15 the URL may list up to eight hosts, separated by commas, each
with its own port (5432 when it gives none):
`user:password@db1:5432,db2:6432` in place of `user:password@host:port`. An empty
entry, or the same host and port twice, is refused. A new connection
goes to the first host of the list that accepts it; each host's
addresses are checked against `--allow-connection` before anything
connects to them, as for one host, and TLS is verified against the name
of the host connected to. Such a URL is accepted by `wasmkeep secrets`
only once every node of the app runs 0.15 or later and the app's upgrade
floor is at 0.15 (`wasmkeep cluster upgrade finalize`): a node of 0.14
refuses the URL, and would fail that binding's calls. A node's own file
(`--connection`, `[dev] connections`) is read by that node alone and is
not gated.

A node without the app's secrets takes the URL from a file:
`wasmkeep serve --connection main=FILE` (the file readable by the
server's user only), and `wasmkeep dev` from the `[dev] connections` file
(`main=postgres://...` lines, kept out of version control; a deploy is
refused when that file sits inside the `[assets]` directory, under any
name, or is a class's configuration file). A node's value wins over the
sealed one.

A component that calls the connector imports `wasmkeep:connect`. A
`[connections]` deploy, a `--connection` secret and such a component are
accepted only once every node of the app runs a release that carries
connectors (0.13 or later), and refused before, naming the release.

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

- `query` and `exec` run one statement in its own transaction; `batch`
  runs up to 100 in one transaction, in order, with no code between them:
  all kept, or none. There are no transactions across calls.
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
  options), never past the event's own deadline. A `timeout-ms` of 0 or
  a deadline already past answers `timeout` without sending anything (the
  SDKs still count it an unknown outcome: they cannot tell it apart). SQL
  with a NUL byte is refused before anything is sent.
- The 4 MiB of request counts each parameter as at least 8 bytes (16 for
  one without text or bytes) plus its text or bytes, so a request under
  it is also under the host's 32 MiB bound on one call as copied out of
  the guest; past either, `too-large`, nothing sent. A request so far
  past them that the copy alone passes the host's 36 MiB limit on any
  host call (about 900,000 empty parameters) traps the event instead, as
  any oversized host call does since 0.13.1; 0.13.0 answered it
  `too-large`.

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
| `unavailable` | No byte of the call can have reached the server: `pool busy`, `node busy`, `not held` (this node no longer holds the actor), or the connect failed | Yes, it cannot run twice |
| `timeout` | The deadline passed after the call was sent: what it changes may have been kept, and may still be | Only if keyed |
| `unknown-outcome` | The connection broke once a byte may have left: what it changes may have been kept | Only if keyed |
| `too-large` | The request or the answer passed a limit. A request over a limit is not sent; after `batch`, nothing is kept; after `query` or `exec`, the statement ran and what it changed may have been kept | Only if keyed |

The SDKs answer the two questions directly: Rust's
`Error::is_safe_to_retry()` and `is_unknown_outcome()`, TypeScript's
`err.safeToRetry` and `err.unknownOutcome`. The host never sends a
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

  `exec` answers 1 when the order is new and 0 when the key was seen; a
  retry, a resend or an event run twice answers 0 and changes nothing.
  `examples/pg` does exactly this, retries once inside the event after an
  unknown outcome, and answers a `503` with `Retry-After` when the outcome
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
it: the caller that never saw the answer gets `unknown-outcome` (or the
event never finished), and the keyed rerun lands once.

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
   running and closes. Until then both pools are open.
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
  pool: above 2 x nodes x `pool` (see [Pool sizing](#pool-sizing)), and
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
  binding, and twice that during a URL rotation; a statement the node gave
  up on can run on after its connection closed, and a partitioned node
  may still hold its connections. **The ceiling is the database's**: set
  the role's `CONNECTION LIMIT` (or a pooler's limit) above
  2 x nodes x `pool`, plus what your own tools need.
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
Supavisor), the connect fails and is logged as `failed`: let the pooler
ignore those two parameters (PgBouncer's `ignore_startup_parameters`) and
set them on the role instead:

```sql
ALTER ROLE shop_orders SET statement_timeout = '31s';
ALTER ROLE shop_orders SET idle_in_transaction_session_timeout = '31s';
```

## Watching it

The [metrics](reference/metrics.md) carry the binding's name, never its
URL: `wasmkeep_connect_calls_total{binding,kind,outcome}`,
`wasmkeep_connect_call_seconds`, `wasmkeep_connect_pool_connections{state}`
(`idle`, `in_use`, `closing`: a connection given up on stays counted as
`closing` until its cancel is answered or `statement_timeout` passes),
`wasmkeep_connect_pool_wait_seconds` and
`wasmkeep_connect_connects_total{outcome}` (`ok`, `refused` by the
allowlist, `tls`, `auth`, `failed`). An authentication failure is logged
once per change of cause, naming the binding and the cause, not the host.
A trace's `connect` span carries the binding, the kind and the outcome,
never SQL or a parameter.
