# How connections work

A **connection** lets your actors and front use a database or service
outside WasmKeep. Your code names the connection. Only the node knows the
address and the password.

| Service | `kind` | Page |
| --- | --- | --- |
| PostgreSQL | `postgres` | [PostgreSQL](postgres.md) |
| MySQL, MariaDB | `mysql` | [MySQL and MariaDB](mysql.md) |
| Redis, Valkey | `redis` | [Redis and Valkey](redis.md) |
| NATS | `nats` | [NATS](nats.md) |
| An S3 bucket of your own | `s3` | [S3](s3.md) |

This page holds what they all share. Each service's page has the code and
what is special about that service.

## Set up a connection

**1. Declare it** in the [project file](../reference/project-file.md#connectionsname):

```toml
[connections.main]
kind = "postgres"
classes = ["orders", "_front"]   # who may use it; "_front" is the front
pool = 5                         # connections per node, 5 by default
```

The name matches `[a-z][a-z0-9_]{0,31}`. An app has at most 8 connections,
of any kinds. A class that is not listed gets `not-allowed`.

**2. Give it a URL.** The URL is a secret. It is never in the project file:

```bash
wasmkeep secrets set --bucket s3://my-bucket/prod --app acme/shop \
  --key secrets.key --connection main < url
```

Start each node with the same key, `--secrets-key secrets.key`. If you have no key
yet, [make one](../deploy/deploying.md#secrets-in-the-bucket).

**3. Open the network**, if the server has a private address. Start each node
with the range and the port:

```bash
wasmkeep serve ... --allow-connection 10.0.0.5:5432
```

**4. Deploy, and call it** by its name:

```ts
import * as pg from "@wasmkeep/sdk/pg";
const rows = pg.query("main", "SELECT id FROM orders WHERE customer = $1", [customer]);
```

## The URL

| Where | How to set it |
| --- | --- |
| A cluster | `wasmkeep secrets set ... --connection main < url`. Remove it with `secrets unset ... --connection main` |
| One node | `wasmkeep serve --connection main=FILE`. It wins over the secret |
| `wasmkeep dev` | A line `main=postgres://...` in the file that `[dev] connections` names |

- The file must be private: mode `0600`, or root's `0640` with the server's
  group. Otherwise the node does not start. In a container, set the
  [mode of the secret file](../deploy/where-to-run.md#secret-files-in-a-container).
- Keep the `wasmkeep dev` file out of version control.
- Percent-encode special characters in the user and password: `@` is `%40`.
  For S3, write the key and the secret as they are.
- A URL that is not valid is refused when you set it. The message says why
  and never shows the URL.
- `env.get` never returns the URL. The node does not write it in a log, a
  metric, a trace or an error. An S3 link does show its endpoint, bucket,
  object key and access key ID.
- Whoever can set the app's secrets can point the connection at any address
  that the node allows.

A URL can list up to **eight hosts**, separated by commas:
`user:password@db1:5432,db2:5432`. Each service's page says how the node
chooses one. S3 takes one endpoint.

### Change the URL

A new password and a new host are the same operation:

1. Create the new user or password. Keep the old one valid.
2. Run `wasmkeep secrets set ... --connection main` with the new URL. Each
   node follows within a few seconds. Calls that already run finish on the
   old URL.
3. Wait until each node has connected with the new URL. Its log says
   `secrets updated`, and it connects at its next call. After that,
   `wasmkeep_connect_connects_total{outcome="ok"}` grows, and `auth` does not.
4. Revoke the old password.

A URL from a `--connection` file changes only when the node restarts. A node
that cannot read the bucket keeps the URL it has. If a restore brings back
the app's secrets, it brings back the old URL too.

## Which addresses a node may reach

| Address | Reached |
| --- | --- |
| Public, over verified TLS | Yes |
| Private, or loopback | Only inside an `--allow-connection` range. `wasmkeep dev` opens the loopback |
| Any address without TLS | Only inside an `--allow-connection` range |

- `--allow-connection` takes an address or a range, with or without a port:
  `10.0.0.5:5432`, `10.0.0.0/8`, `'[fd00::/8]:5432'`. Repeat it as needed. In
  a [node file](../reference/node-file.md) it is `allow-connection`, for each app.
- `--allow-outbound` is for HTTP. It does not open a range to connections,
  and `--allow-connection` does not open one to HTTP.
- The ports blocked for outbound HTTP are blocked here too. Open one with
  `--allow-outbound-port`.
- The node checks the real address each time it connects. A name that later
  points to an address outside these rules is refused.
- TLS certificates are checked against the host name in the URL, with the
  public authorities and those of `--outbound-ca`.

### Limit one connection to some addresses

`allow-connection` in the project file narrows what the node allows, for one
connection:

```toml
[connections.cache]
kind = "redis"
classes = ["orders"]
mode = "sentinel"
master = "mymaster"
allow-connection = ["10.0.1.0/24", "10.0.2.7:26379"]
```

- List at most 16 addresses or ranges, no names. Write a range from its first
  address: `10.0.1.0/24`, not `10.0.1.5/24`.
- It never opens an address that the node refuses.
- List every server: all the hosts of the URL, the sentinels, and each node
  of a cluster.
- An address outside the list never receives the password. The call answers
  `not-allowed` and names `allow-connection`.
- It applies in `wasmkeep dev` too. A list made for production refuses a
  database on `127.0.0.1`.
- A deploy that changes the list ends open transactions and closes idle
  connections.

## What an error means

| Error | What happened | Call again? |
| --- | --- | --- |
| `not-allowed` | Nothing was sent. The connection does not exist, has another kind or no URL, the class is not listed, the node refuses the statement, or the connection's own `allow-connection` refuses the address | No |
| `unavailable` | Nothing ran. The text says why, see below | Yes, it cannot run twice |
| `timeout` | The call was sent, and no answer came in time. A write may have run, or may still run | Only with a [key](#make-every-write-safe-to-repeat) |
| `unknown-outcome` | The connection broke after the call was sent. A write may have run | Only with a key |
| `too-large` | A request over a limit was not sent. When the answer was over a limit, the write may have run | Only with a key |

Each service adds its own error, for what the server refused: `sql`,
`server`, `jetstream`, `no-responders`, `bucket` or `conflict`.

`unavailable` comes with one of these texts:

| Text | Meaning |
| --- | --- |
| `pool busy` | All connections stayed busy for 1 s, or too many calls wait already. [Raise `pool`](#pools) |
| `node busy` | The node, or this app's part of it, runs too many calls already |
| `breaker open` | [The server is down](#when-the-server-is-down) |
| `no pool share` | This node has no part of [`pool-total`](#a-limit-for-the-whole-cluster-pool-total) yet |
| `the connection could not be opened` | The network, TLS or login failed, or the node may not reach this address. The node's log and `wasmkeep_connect_connects_total` say which |
| `not held` | This node no longer runs the actor |
| `no connection in time` | No connection was free or could be opened before the call's time ended |
| `no time left` | S3: the call's time ended before it was sent |
| `pool retired` | The URL or the settings just changed. Call again |
| `could not check the bucket` | S3: the node could not make sure that this is not its own bucket |

The SDKs answer both questions for you. In Rust,
`Error::is_safe_to_retry()` and `is_unknown_outcome()`. In TypeScript,
`err.safeToRetry` and `err.unknownOutcome`. The other SDKs have the same two.

The node never sends a call twice by itself. If you retry, wait a little
longer each time. You can also answer your own caller `503`.

Calls time out after 5 s for PostgreSQL, MySQL and S3, and after 2 s for
Redis and NATS. Each call can ask for another time. It never lasts longer than
the event, 30 s.

### Read the server's own message

Your code gets the error code and a fixed text, never the server's own
message: it could contain the password. The message is in the node's log, at
level `info`, with the app and the connection. S3 messages are at level
`debug`.

- The log can contain row values and user names. Keep it private.
- A password of 8 bytes or more is replaced with `<password>`. A shorter one
  is not, so use a long random password.
- A message is cut at 4,096 bytes. An app logs at most 50 a second, with
  bursts of 100; a node, 1,000 a second. Dropped messages are counted in a
  warning.

## Make every write safe to repeat

**An event can run again.** A client sends a request again after a `503`. An
alarm or a workflow step is retried. After a node dies, the event can run on
another node. For a short time, the old node can even still be writing.

So each write to an outside service must be safe to run twice. Give it a
**key**, and let the server refuse the second copy. Each service's page shows
how.

- **Take the key from the request:** an `Idempotency-Key` header, an order
  number that the client chose, or the key of a workflow step. You can also
  make a random key and save it before you send.
- **Never make the key from a counter in the actor.** After a restore the
  counter goes back. A new write then gets an old key, and the server drops it
  silently. A `peer-held` class can go back too, after an accepted loss.
- **Key every statement**, not only the first insert. A plain
  `orders = orders + 1` counts twice.
- **Keep the keys** as long as a client may send again, and as long as the
  oldest backup that you may restore.

**The two databases are separate.** No transaction covers the actor's own
data and the outside service. One write can land without the other. If the
event fails, the outside write stays. Backups of the bucket do not contain it.
Reads are separate too: the server may not show yet what the actor knows.

To send something that must follow the actor's own data:

1. In one transaction, save what to send with its key, and set an
   [alarm](../build/concepts.md#alarms). Commit with `exec-durable`
   ([the code](../build/apis-outside.md)). In a `peer-held` class, call
   `storage.flush` after it.
2. Send it from the alarm, with the key.
3. Mark it as sent.

A failure can then repeat the send, but never lose it.

## Pools

Each node keeps a pool of open connections, for each app and each connection.
Actors and the front share it. Two apps never share one.

| Limit | Value |
| --- | --- |
| Connections per node | `pool`, 5 by default. A node opens at most 32, whatever the file says |
| One class, when several are listed | `pool - 1`. So `pool` must be 2 or more |
| Idle connection | Closed after 60 s |
| Calls that wait | At most 4 x `pool`, each for 1 s. Then `pool busy` |
| Calls at once on a node | 256 for all connections, divided equally between the apps |
| After a failed connect | A pause before the next try: 100 ms, doubling up to 10 s |

**How large?** Calls per second times the time of one call. 200 calls a
second of 10 ms need 2 connections. Start with the default. Raise `pool` when
you see `pool busy`, or when `wasmkeep_connect_pool_wait_seconds` grows.

**At the server**, allow more than nodes x `pool`, plus:

- a few per node. To stop a slow call, the node can need a second connection
  for a moment. This is the case for MySQL, and for PostgreSQL behind
  PgBouncer;
- what your own tools need.

A node that is frozen or cut off can keep its connections open for a while, so
set the hard limit at the server.

A front that calls a connection can be reached by anyone. Give it a
[rate limit](../reference/project-file.md#limitsname).

Each app reserves 512 file descriptors for its connections. If a node serves
many apps, raise its [open files limit](../reference/socket-limits.md#open-files).

## A limit for the whole cluster: `pool-total`

`pool` is per node, so each new node adds connections at the server.
`pool-total` sets one limit for all the nodes together:

```toml
[connections.main]
kind = "postgres"
classes = ["orders", "_front"]
pool-total = 40   # for the whole cluster, 1 to 4096
# pool = 16       # optional: the most for one node
```

- Each node gets an equal part. The parts change when a node joins or leaves.
- **Set it to at least the number of nodes you may grow to**, and to twice that
  when several classes share the connection. With less, some nodes get no part.
  `wasmkeep deploy` refuses this, and `cluster status` warns about it.
- A node without a part answers `unavailable("no pool share")`. This is normal
  for a few seconds after a node joins, 30 s at most. If it lasts, raise the
  total.
- A part comes back about 30 s after a node stops, and about a minute after
  a node dies.
- The limits of the table above use the node's part in place of `pool`.
- At the server, allow the total plus what one node may hold, plus the few
  extra connections above. A dead node's connections stay open until the
  server drops them. For PostgreSQL, set `tcp_keepalives_idle` and
  `tcp_user_timeout`.
- Behind PgBouncer, compare the total with `max_client_conn`. For a Redis
  cluster, the total covers all its primaries together.

`cluster status` shows each node's part.
[ADR 0055](../adr/0055-pool-limits-for-a-whole-cluster.md) explains the rules.

## When the server is down

After 5 failures in a row, the node stops trying for 1 s. Every call then
answers `unavailable("breaker open")` at once. After the pause, one call goes
through. If it fails, the pause doubles, up to 5 s. If the server answers,
calls flow again. So a server that is back is used within 5 s.

Only two things count as a failure:

- the server could not be reached;
- a call was sent, and the server said nothing for at least 1 s before the
  call timed out.

An error from the server, a refused login or a broken connection does not
count. Each connection has its own breaker on each node. A new URL starts
with a closed one.

## What to watch

| Metric | Look for |
| --- | --- |
| `wasmkeep_connect_calls_total` | Outcomes other than `ok` |
| `wasmkeep_connect_pool_wait_seconds` | Growing: raise `pool` |
| `wasmkeep_connect_pool_connections{state="idle"}` | Always high: lower `pool` |
| `wasmkeep_connect_connects_total` | `refused` (address), `tls`, `auth`, `failed` |
| `wasmkeep_connect_breaker_state` | 1: the server does not answer |
| `wasmkeep_connect_failovers_total` | The node moved to another server |

All of them are in the [metrics reference](../reference/metrics.md). Labels
and traces show the connection's name, never the URL, a statement or a value.

The design is in
[ADR 0032](../adr/0032-external-databases-and-brokers.md).
