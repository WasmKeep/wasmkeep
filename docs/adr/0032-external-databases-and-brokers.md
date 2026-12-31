# 0032. External databases and brokers

- Status: accepted (2026-12-02), not built. Proposed on 2026-11-14;
  accepted after the adversarial review of its security and failure
  sections, whose findings are applied in this text. The points the
  build must settle first are listed under
  [Build questions](#build-questions).
- Date: 2026-11-14, revised 2026-12-02
- Milestone: `0.13.0` for the PostgreSQL connector, `0.14.0` for Redis
  and Valkey, `0.15.0` for MySQL and NATS (see
  [Next](../../ROADMAP.md#next) in ROADMAP.md). The record was written
  for 0.4.2, to answer whether outbound HTTP is enough before anyone
  built on the answer.
- Follows: [ADR 0016](0016-secrets-in-the-bucket.md) (secrets),
  [ADR 0021](0021-the-app-model.md) (the app is the unit),
  [ADR 0023](0023-the-front.md) (the front),
  [ADR 0025](0025-calling-several-actors-at-once.md) (deadlines inside an
  event), [ADR 0026](0026-the-project-file.md) (the project file),
  [ADR 0029](0029-a-database-client-as-an-sdk-pattern.md) (a database kept
  by one actor),
  [ADR 0033](0033-data-access-export-and-online-backup.md) (backups and
  restores),
  [ADR 0036](0036-per-node-ingress-rate-limits.md) (ingress rate limits),
  [ADR 0037](0037-socket-session-admission.md) (the descriptor budget),
  [ADR 0038](0038-several-apps-per-process.md) (several apps in one
  process),
  [ADR 0043](0043-rolling-upgrades.md) (the floor and the gate table),
  [ADR 0044](0044-traces.md) (traces) and
  [ADR 0046](0046-a-write-acknowledged-once-another-node-holds-it.md)
  (`peer-held` classes).
- Amended 2026-12-19 (after 0.16.1): a Redis server's error reaches the
  guest as its checked first word and the node's text, its own text in
  the node's log; see "Amendment of 2026-12-19: a Redis error keeps its
  first word" at the end.
- Amended 2026-12-18 (after 0.16.1): no text of a SQL server's error
  reaches the guest, which gets its codes and the node's text; the
  server's text goes to the node's log (section 9); see "Amendment of
  2026-12-18: a SQL error carries the node's text" at the end; and a
  rollback-duration histogram, and a transaction's calls counted and
  traced as plain calls are ("Amendment of 2026-12-18: transactions'
  follow-ups").
- Amended 2026-12-15 (0.16.0): a binding may narrow where its
  credentials go (`allow-connection`); see "Amendment of 2026-12-15:
  where a binding's credentials may go" at the end.
- Amended 2026-12-12 (0.15.0): a connection's URL may list several
  hosts, each checked by the connection policy; see "Amendment of
  2026-12-12" at the end. Amended 2026-12-12 (0.15.0, NATS): `publish`
  waits for a stream's acknowledgement only when its options ask
  (`jetstream`), since the node does not discover whether a subject
  belongs to a stream; without them it returns at the server's `PONG`
  (section 4, "MySQL and NATS").
- Amends: ADR 0016 (a secrets scope for connections), ADR 0026 (a
  `[connections]` table), and the `actor` and `front` worlds (a new
  imported package).

## Context

An actor is a WASI 0.2 component. Its only way out of the sandbox is
outbound HTTP (`wasi:http/outgoing-handler`): the host resolves the name,
refuses private and reserved addresses unless the operator opened a range
with `--allow-outbound`, refuses the ports browsers block, checks TLS
against the name, and allows 16 requests in flight per actor and 256 per
node ([concepts](../build/concepts.md#what-an-actor-cannot-do),
[security](../reference/security.md)). Toolchains import `wasi:sockets` anyway, so
the host links it inert: every socket and lookup is refused.

The question asked: *if an app needs an external database, is HTTP
enough, or should WasmKeep offer something else?* "External" means a
database or broker that exists outside the cluster and outlives it:
PostgreSQL, MySQL, Redis or Valkey, NATS. It is shared with other systems,
holds more than 1 GB, takes many writers at once, or answers queries
across every entity, which actors do not
([actors or a database](../operate/failover-and-scaling.md#actors-or-a-database)).

[ADR 0029](0029-a-database-client-as-an-sdk-pattern.md) answers a
different need: tables several actors share, kept *inside* the cluster by
one actor, replicated and failed over with it. Both stay:

| Need | Use |
| --- | --- |
| Per-entity state (a user, a room, a cart) | The actor's own SQLite |
| Tables the app's actors share, owned by the app, within one actor's throughput | A database kept by one actor (ADR 0029) |
| A database other systems also use, larger than 1 GB, many concurrent writers, analytics | An external database (this record) |
| Messages to or from other systems | An external broker (this record) |

### What HTTP reaches today

Read on 2026-11-14 from each vendor's documentation:

| Service | Over HTTP | What it does not cover |
| --- | --- | --- |
| Neon ([serverless driver](https://neon.com/docs/serverless/serverless-driver)) | One query per request, or several in one non-interactive transaction (`transaction()`) | Interactive transactions and sessions need its WebSocket mode, which outbound HTTP cannot open. The HTTP endpoint is the JavaScript driver's protocol; no Neon reference for it was found for other languages. Its language-neutral HTTP API is the PostgREST-style [Data API](https://neon.com/docs/data-api/overview), not SQL |
| Supabase ([Data API](https://supabase.com/docs/guides/api)) | PostgREST over the schema, functions through `rpc` | No SQL text; each request is its own transaction ([PostgREST](https://docs.postgrest.org/en/stable/references/transactions.html)), so atomicity across statements means writing a database function |
| PlanetScale, MySQL ([serverless driver](https://planetscale.com/docs/vitess/tutorials/planetscale-serverless-driver)) | SQL over HTTP through `@planetscale/database` | A JavaScript driver; no reference for its HTTP protocol was found for other languages |
| PlanetScale, Postgres ([serverless driver](https://planetscale.com/docs/postgres/connecting/serverless-driver)) | Through Neon's driver, pointed at PlanetScale | The same limits as Neon's HTTP mode |
| Upstash Redis ([REST API](https://upstash.com/docs/redis/features/restapi)) | Any command; a pipeline endpoint (not atomic) and a multi-exec endpoint (atomic) | No blocking commands, no `WATCH`; subscribe is server-sent events |
| Turso / libSQL ([HTTP API](https://docs.turso.tech/sdk/http/reference)) | SQL in pipelines, with a baton to continue a stream, so interactive transactions across requests | A transaction must finish within seconds; this is SQLite's dialect, not Postgres |
| NATS ([Synadia HTTP Gateway](https://docs.synadia.com/platform/http-gateway)) | Key-value and object store; publish, subscribe and request/reply marked experimental (the page's list is dated June 2024) | Synadia's product, not part of `nats-server`; nothing in core NATS speaks HTTP |
| Valkey / Redis ([protocol](https://valkey.io/topics/protocol/)) | Nothing | RESP over TCP; no first-party HTTP interface |
| A self-hosted PostgreSQL or MySQL | Nothing, unless the operator runs a gateway (PostgREST, for example) and opens it with `--allow-outbound` | Everything the gateway does not expose |

So HTTP is enough for managed services built for serverless platforms,
and only for them, and mostly from JavaScript. It reaches no self-hosted
Valkey, MySQL or PostgreSQL without a service in between, no NATS without
Synadia's gateway, and no interactive Postgres transaction at all.

### What the others do

- **Spin** has host interfaces for PostgreSQL, MySQL and Redis
  ([world](https://github.com/spinframework/spin/blob/main/wit/world.wit),
  [relational databases](https://spinframework.dev/v3/rdbms-storage)).
  The guest opens a connection with the address
  ([`postgres.wit`](https://raw.githubusercontent.com/spinframework/spin/main/wit/deps/spin-postgres@4.2.0/postgres.wit):
  `open(address)`), usually from a variable, so the connection string,
  credentials included, passes through guest code. The manifest's
  `allowed_outbound_hosts` lists the hosts a component may reach, by
  scheme (`postgres`, `mysql`, `redis`), host and port
  ([manifest](https://spinframework.dev/v3/manifest-reference)). Its
  Postgres WIT has a rich value type (dates, timestamps, UUID, JSONB,
  decimal, ranges, arrays) and no transaction function. A Redis trigger
  delivers subscribed messages to components
  ([Redis trigger](https://spinframework.dev/v3/redis-trigger)). Whether
  it pools connections across requests is not documented; not confirmed
  here.
- **wasmCloud 2** replaced its out-of-process capability providers with
  host plugins: `wasmcloud:postgres`, `wasmcloud:nats`,
  `wasi:keyvalue` and others
  ([host plugins](https://wasmcloud.com/docs/overview/hosts/plugins)).
  The operator declares each plugin with its configuration and secrets;
  by default a workload may not supply its own connection addresses or
  credentials, and a manifest that tries is refused at deploy. It also
  gives components outbound `wasi:sockets` TCP, checked against allowed
  hosts and an address policy
  ([network access](https://wasmcloud.com/docs/wash/developer-guide/network-access-and-socket-isolation/)).
- **Cloudflare Workers** give code raw TCP (`connect()`,
  [TCP sockets](https://developers.cloudflare.com/workers/runtime-apis/tcp-sockets/)),
  opened per request, and put **Hyperdrive** in front of Postgres and
  MySQL: a pool near the database, in transaction mode, so session state
  (`SET`, session advisory locks) does not survive between transactions
  ([how Hyperdrive works](https://developers.cloudflare.com/hyperdrive/concepts/how-hyperdrive-works/)).
  The database's address and credentials are set in the Hyperdrive
  configuration, and the Worker reads a connection string from its
  binding.

### What changed in WASI

WASI 0.3 was released on 2026-06-11, and Wasmtime 46 and later enable it
by default ([WASI 0.3](https://wasi.dev/releases/wasi-p3)); WasmKeep pins
Wasmtime 50 and links only the `p2` interfaces. Tokio 1.51 added
networking on `wasm32-wasip2`, still behind `--cfg tokio_unstable`
([tokio#7933](https://github.com/tokio-rs/tokio/pull/7933)). So "guest
drivers cannot work" is no longer true for Rust. The case against
sockets in each actor below rests on other grounds. Among the WASI
proposals, sockets and HTTP are at phase 3, key-value and messaging at
phase 2, SQL at phase 1
([proposals](https://github.com/WebAssembly/WASI/blob/main/docs/Proposals.md)).

## Decision

### 1. Outbound HTTP stays the general path

Nothing about outbound HTTP changes. An app that uses a database with an
HTTP API (the table above) keeps doing so: the guide gets a page that
lists them, with the same limits as any outbound request. Credentials for
those services are the app's secrets, read with `env.get`, as today.

### 2. Host connectors for the protocols HTTP does not reach

The host gains **connectors**: WIT interfaces whose calls the node runs
over a pool of connections it keeps. In order:

1. **PostgreSQL**: `query`, `exec` and `batch` (several statements, one
   transaction, no code between them).
2. **Redis and Valkey**: one command, a pipeline, an atomic batch.
3. **PostgreSQL transactions across calls** within one event (section 6).
4. **MySQL**: the shape of PostgreSQL's.
5. **NATS publish** and request/reply.

Each comes in its own change, with its SDK functions in Rust and
TypeScript. NATS subscribe, which would wake actors with messages, is a
larger design, left out (Not decided here).

Why a host interface and not an SDK pattern, as ADRs 0015, 0019 and 0029
chose: a pattern can only use outbound HTTP, which is what does not reach
these services; and only the host can keep a connection across events,
across instances and across the many actors of a class.

Why not `wasi:sockets` in each actor (section 14 weighs it in full):

- **Connections do not fit actors.** An actor's instance is discarded
  when it hibernates, traps or moves, so its connection dies with it, and
  each wake pays a TCP and TLS handshake and authentication. A thousand
  resident actors would hold a thousand connections, where Postgres
  serves a few hundred well.
- **Credentials would be in the guest.** A driver needs the password.
  With a connector the node holds it and the guest names a binding.
- **Most SDKs have no driver.** QuickJS and StarlingMonkey (TypeScript)
  have no TCP drivers; componentize-py, TinyGo, C, Zig, D and MoonBit
  would each need one. A WIT interface is one binding per SDK.
- **The policy is per connection either way.** Sockets would need the
  same address checks outbound HTTP has, done at each `connect`.

### 3. Bindings: a name the app declares, a URL only the node reads

A **connection** is a named binding of an app: a kind, the classes that
may use it, and a URL kept as a secret. The guest names the binding,
never a host. In `wasmkeep.toml` (ADR 0026):

```toml
[connections.main]
kind = "postgres"               # postgres | redis | mysql | nats
classes = ["orders", "_front"]  # who may use it; "_front" is the front
pool = 5                        # connections per node, default 5
max-rows = 10000                # optional, at most the default (section 8)
max-bytes = 8388608             # optional, at most the default (section 8)
# transaction-timeout-ms = 5000 # with transactions across calls (section 6), not before

[connections.cache]
kind = "redis"
classes = ["sessions"]
```

- `kind` and `classes` are required; the other keys are optional, and
  any other key is refused, as everywhere in the file. A binding name is
  `[a-z][a-z0-9_]{0,31}`: no `-`, because the name is also a secret's
  name and the left side of a `NAME=URL` line. An app has at most 8
  bindings. A class or `_front` listed that the file does not define is
  refused, and so is an empty `classes`.
- **In the manifest**, one line per binding, bindings in name order,
  classes in name order, every field always written:
  `connection <binding> <kind> <pool> <max-rows> <max-bytes> <class,...>`.
  A line the reader cannot parse, a binding named twice, or a class the
  manifest does not define makes the manifest unreadable, as for every
  other line. `transaction-timeout-ms` is not in the first build's file
  or manifest; it arrives with its slice.

- **The file holds no host and no credential.** ADR 0026 keeps values
  and anything specific to one environment out of the file; staging and
  production reach different databases with the same file. The URL is a
  secret.
- **The URL is a secret in a scope of its own**, `_connection`, named by
  the binding:

  ```bash
  wasmkeep secrets set --bucket s3://b/prod --app acme/shop --key k --connection main < url
  ```

  `env.get` never returns it, in any class or the front, so guest code
  never holds it. The whole URL is the secret
  (user, password, host, port, database and `sslmode`, in one
  `postgres` URL),
  so a password rotation and a move to another host are the same
  operation.
- **What the file's list protects.** `classes` is the allowlist: a class
  not listed gets `not-allowed` on every call to the binding, so a
  compromised or careless class cannot reach a database it was not given.
  It does not decide *where* a binding connects. That is decided by
  whoever can set the app's secrets, within the node's connection allowlist
  (section 9), which is the operator's ceiling. An allowlist of hosts in
  the file would be environment-specific and would only check what the
  same people already control; it is left out (Not decided here).
- **Nodes without the app's secrets.** `wasmkeep dev`, `serve` without
  `--app`, and a node run with `--no-secrets` read only node files
  (ADR 0016). For them the URL comes from a node file too:
  `--connection main=FILE` (a file holding the URL, readable only by the
  server's user, like `--env` files), and `[dev] connections = ".connections.local"`
  for `wasmkeep dev` (`NAME=URL` lines, kept out of version control like
  `[dev] env`). A node value wins over the sealed one by name, as `--env`
  does over secrets. In a node file with several apps (ADR 0038),
  `connection` is a key of the app's table, never of the process: a URL
  given to one app is not visible to another. The `[dev] connections`
  file is never collected as an asset or sent by `deploy`, as for
  `[dev] env`.
- **A binding without a URL** fails its calls with
  `not-allowed("connection main has no URL")`, and is reported once in
  the log, like a missing required name (ADR 0016). `requires` does not
  list connections; a class's events run without one.

### 4. The package: `wasmkeep:connect`

A new package, `wasmkeep:connect@0.1.0`, with one interface per kind,
imported by `actor-core` and `front-core`. A separate package rather
than interfaces in `wasmkeep:actor@0.2.0`: the Postgres value type will
change while connectors are young (arrays, composite types, streamed
rows), and a 0.x package of its own can break without touching the
actor package that every built component imports. Adding the imports to
the worlds changes nothing for a component that does not use them
([versions](../build/languages.md#upgrading-an-sdk)). Every copy of the WIT carries
it.

**What `0.1.0` holds.** `0.1.0` is exactly the interface `types` and the
interface `postgres` with `value`, `column`, `rows`, `statement`,
`outcome`, `sql-error`, `error`, `options`, `query`, `exec` and `batch`,
and, since 0.14.0, the interface `redis` with `node`, `reply`, `error`,
`options`, `command`, `pipeline` and `atomic`, as
[`connect.wit`](../../crates/wasmkeep-wit/wit/deps/connect.wit) has it
(the draft below gained an `error` node; the refused commands gained
`BRPOPLPUSH`, the replication ones, `READONLY`, `READWRITE`, `ASKING` and
more administrative ones, `SYNC` and `PSYNC` because they turn the
connection into a replication stream), and, since 0.15.0, the interfaces
`mysql` and `nats` as that file has them (see "MySQL and NATS" below for
how they differ from this section's words). The `transaction` resource and `begin`
shown below were drafts: 0.15.0 builds them as an interface of their own,
`postgres-transactions` (word `connect-postgres-transactions`), with
`options` on `query` and `exec` and methods `commit` and `rollback`; see
section 6. Each later slice adds an interface, never a function to a shipped
one, and brings its own capability word (`connect-redis`,
`connect-postgres-transactions`, …), gated like `connect` (section 15). 0.15.0 links
`mysql` (`kind = "mysql"`, word `connect-mysql`; its choice of host reads
`@@global.read_only` and `super_read_only`, as PostgreSQL's reads
`transaction_read_only`), and `nats` (`kind = "nats"`, word
`connect-nats`; `nats://` or `tls://`, the URL's servers a NATS
cluster's, the servers a server names never followed; the JetStream API,
`$SYS.` and `_INBOX.` subjects refused to guests). The first build
accepts `kind = "postgres"` only; another kind in the project file is
refused at deploy with the release that will carry it. 0.14.0 adds
`kind = "redis"`.

#### PostgreSQL

```wit
package wasmkeep:connect@0.1.0;

/// Errors every connector returns.
interface types {
    variant connect-error {
        /// The binding does not exist, the caller's class is not listed,
        /// it has no URL, or the call is refused as asked (a statement
        /// that controls the transaction outside `transaction`, a
        /// blocking Redis command).
        not-allowed(string),
        /// No byte of this call can have reached the server: no
        /// connection in time, the connect refused (unreachable, TLS,
        /// authentication), the node too busy, or the node no longer
        /// holds this actor. Safe to retry.
        unavailable(string),
        /// The deadline passed after the call was sent. Whatever the
        /// statement does may have happened, and may still happen.
        timeout,
        /// The connection broke when a byte of the call may already
        /// have left. Whatever the statement does may have happened.
        unknown-outcome(string),
        /// The request or the answer passed a limit (section 8). A request
        /// over a limit is not sent. An answer over a limit: in `batch`,
        /// nothing is kept; in `query`, the statement ran and what it
        /// changed may have been kept, only its rows are lost.
        too-large,
    }
}

interface postgres {
    use types.{connect-error};

    /// A value, as a parameter or in a row. Types without a case travel
    /// as their text form (`text`), and Postgres casts a text parameter
    /// where the statement says so (`$1::inet`).
    variant value {
        null,
        boolean(bool),
        int16(s16),
        int32(s32),
        int64(s64),
        float32(f32),
        float64(f64),
        text(string),
        bytea(list<u8>),
        /// Exact decimal text: `-12.50`, `NaN`.
        numeric(string),
        /// `xxxxxxxx-xxxx-...`, lowercase.
        uuid(string),
        /// `json` and `jsonb`, as text.
        json(string),
        /// ISO 8601: `2026-11-14`, `13:05:00.25`.
        date(string),
        time(string),
        /// Without time zone, ISO 8601, microseconds.
        timestamp(string),
        /// Microseconds since the Unix epoch, UTC.
        timestamptz(s64),
        /// A column of a type with no case above: its type OID and text.
        other(tuple<u32, string>),
    }

    record column {
        name: string,
        /// The type OID, as Postgres sends it.
        type-oid: u32,
    }

    record rows {
        columns: list<column>,
        values: list<list<value>>,
    }

    record statement {
        sql: string,
        params: list<value>,
        /// Answer rows (a `SELECT`, or `RETURNING`), else the count.
        rows: bool,
    }

    variant outcome {
        rows(rows),
        changed(u64),
    }

    record sql-error {
        /// The SQLSTATE code: `23505` for a unique violation.
        sqlstate: string,
        message: string,
        detail: option<string>,
        /// The failed statement's index, in a batch.
        statement: option<u32>,
    }

    variant error {
        sql(sql-error),
        connect(connect-error),
    }

    record options {
        /// Milliseconds; default 5,000, never past the event's deadline.
        timeout-ms: option<u32>,
    }

    /// One statement that returns rows, on a pooled connection.
    query: func(binding: string, sql: string, params: list<value>, options: options)
        -> result<rows, error>;

    /// One statement that returns no rows; returns the rows changed.
    exec: func(binding: string, sql: string, params: list<value>, options: options)
        -> result<u64, error>;

    /// Several statements in one transaction, in order, with no code
    /// between them: all kept, or none. One outcome per statement.
    batch: func(binding: string, statements: list<statement>, options: options)
        -> result<list<outcome>, error>;

    /// Slice 3 (section 6): a transaction across calls, within this event.
    resource transaction {
        query: func(sql: string, params: list<value>) -> result<rows, error>;
        exec: func(sql: string, params: list<value>) -> result<u64, error>;
        /// Commits and returns the connection to the pool.
        commit: static func(this: transaction) -> result<_, error>;
        /// Dropping a transaction without `commit` rolls it back.
    }

    begin: func(binding: string, options: options) -> result<transaction, error>;
}
```

- **One statement per text**, sent with the extended protocol (parse,
  bind, execute), so parameters are never formatted into the SQL and a
  `;` cannot smuggle a second statement.
- **No statement may control the transaction**: `BEGIN`, `COMMIT`,
  `ROLLBACK`, `SAVEPOINT`, `RELEASE`, `PREPARE TRANSACTION`, refused with
  `not-allowed` before anything is sent, by the first keyword as ADR 0029
  checks it. Also refused: `LISTEN`, `UNLISTEN`, `COPY`, `SET` and
  `RESET` outside a transaction (they would outlive the call on a pooled
  connection; `SET LOCAL` inside a `batch` or `transaction` is fine).
  What this check cannot see (`set_config`, session advisory locks) is
  undone by the reset after every call (section 7).
- **A statement is prepared unnamed**, so no prepared statement outlives
  its call; caching prepared statements per connection is an
  optimisation for later.
- `exec` outside a batch commits on its own, as Postgres does.

#### Redis and Valkey

```wit
interface redis {
    use types.{connect-error};

    /// A reply, flattened: RESP nests (an `EXEC`'s answer, a stream
    /// entry), WIT cannot. Nodes are in order, an `array(n)` or `map(n)`
    /// followed by its n children (2n for a map). The SDKs rebuild the tree.
    variant node {
        nil,
        status(string),
        integer(s64),
        double(f64),
        boolean(bool),
        bulk(list<u8>),
        array(u32),
        %map(u32),
        /// An error inside an array (a script's table).
        error(string),
    }

    record reply {
        nodes: list<node>,
    }

    variant error {
        /// The server answered an error: `WRONGTYPE ...`.
        server(string),
        connect(connect-error),
    }

    record options {
        /// Milliseconds; default 2,000, never past the event's deadline.
        timeout-ms: option<u32>,
    }

    /// One command: `["SET", "k", "v", "NX"]`.
    command: func(binding: string, args: list<list<u8>>, options: options)
        -> result<reply, error>;

    /// Several commands in one round trip, not atomic: one result each.
    pipeline: func(binding: string, commands: list<list<list<u8>>>, options: options)
        -> result<list<result<reply, string>>, connect-error>;

    /// Several commands as `MULTI` ... `EXEC` on one connection: run
    /// together, with no other client's command between them. As in
    /// Redis, a command that fails at run time does not undo the others.
    atomic: func(binding: string, commands: list<list<list<u8>>>, options: options)
        -> result<list<result<reply, string>>, connect-error>;
}
```

Refused with `not-allowed` before anything is sent, because they would
block a pooled connection or change it for the next caller: blocking
commands (`BLPOP`, `BRPOP`, `BLMOVE`, `BLMPOP`, `BZPOPMIN`, `BZPOPMAX`,
`BZMPOP`, `XREAD` and `XREADGROUP` with `BLOCK`, `WAIT`, `WAITAOF`), the
subscribe family, `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`,
`SELECT`, `AUTH`, `HELLO`, `CLIENT`, `MONITOR`, `RESET`, `QUIT`, and the
administrative ones (`CONFIG`, `DEBUG`, `SHUTDOWN`, `REPLICAOF`,
`FLUSHALL`, `FLUSHDB`, `SCRIPT KILL`, `FUNCTION KILL`), and since 0.16
the ones that make the server connect to an address the caller names
(`MIGRATE`, `SENTINEL`, beside `REPLICAOF`, `SLAVEOF`, `FAILOVER` and
`CLUSTER`), on every binding: section 9 holds for the server's own
connections too, as far as the node can see them (a script calling
`MIGRATE` is the Redis user's ACL to refuse: each connection probes
whether its user may run `MIGRATE` or `CLUSTER MEET`, and while either
is open, scripts and functions answer `not-allowed`). Scripts
(`EVAL`, `FCALL`) are allowed: they are how Redis does a conditional
write atomically, and they are bounded by the call's timeout like any
command, after which the connection is closed. Cluster mode (`MOVED`,
`ASK`) is not followed in the first slice.

#### MySQL and NATS

MySQL gets the shape of `postgres` (`query`, `exec`, `batch`, later
`transaction`), with its own value type and errors carrying the MySQL
error number and SQLSTATE; its WIT is written when it is built. NATS
gets `publish(binding, subject, headers, payload)`, which returns once
the server has the message (after a flush for core NATS, after the
stream's acknowledgement when the subject belongs to a JetStream stream),
and `request(binding, subject, headers, payload, options)`, which waits
for one reply.

As written in 0.15.0: `mysql` has a value type of its own (signed and
unsigned integers, `decimal`, `text` and `bytes` told apart by the
column's character set, `datetime` for both `DATETIME` and `TIMESTAMP`),
and `exec` returns the rows matched with the `AUTO_INCREMENT` value
generated, since MySQL has no `RETURNING` and the session that could
answer `LAST_INSERT_ID()` is reset before the next call. `nats`'s
`publish` takes `options` too, and waits for a stream's acknowledgement
only when they ask for it (`jetstream`): the node does not ask the server
whether a subject belongs to a stream. A request nobody answers is
`no-responders`, and a stream's refusal is `jetstream` with its codes.

### 5. When a connector can be called

- In any event of an actor (`on-init`, requests, calls, alarms, socket
  events) and in any front request.
- **Each call counts against the event's wall clock, not its CPU
  budget**, like outbound HTTP and `actors.call`. Its timeout is the
  smaller of the one it asks for and the event's remaining wall less the
  margin ADR 0025 keeps for answering. A call started with less than that
  margin left fails with `timeout` at once.
- **Calls run one at a time** within an event, as outbound requests do
  without the SDK's batch helper: the guest is blocked in one host call
  at a time, which ADR 0048 keeps in both worlds. `call-many`-style
  batches across bindings are not provided; `pipeline` and `batch` are
  the batches.
- **An event stopped** (wall clock, CPU, trap) cancels its call: a
  Postgres `CancelRequest` for the running statement, and the connection
  is closed rather than returned to the pool. The cancel is best effort:
  it has no acknowledgement, and closing the socket does not by itself
  stop a statement the server is running (section 7). An open
  transaction is rolled back by the server once it notices the
  connection closed.
- **An actor's call is refused with `unavailable("not held")` unless the
  node holds the actor** (ADR 0020), checked when the call starts; a node
  that has stopped replicating an actor refuses that actor's connector
  calls the same way, as it refuses its outbound requests. It is
  `unavailable` and not `not-allowed` because the next owner would serve
  the call. **It is not fencing.** A node whose hold lapses during a
  call finishes it, and the external database has no way to know.
  Section 10 says what that means for writes. A front has no hold and is
  not checked.
- **A move or a drain** (ADRs 0014, 0017) waits for the running event
  like any other, so a call or a transaction never crosses to another
  node: it ends with its event, on the node that began it. After a
  takeover, the old node's event can still run until its own deadline
  (no fencing, section 10). A transaction it holds keeps its row locks
  until the host's limit or, if the node is frozen, until the server's
  own timeouts end it (section 7), and the new owner's statements wait
  behind them for that long.

### 6. Transactions across calls (slice 3)

`batch` covers what Neon's HTTP mode, Hyperdrive's transaction mode and
ADR 0029 cover: several statements, one transaction, no code between
them. Most writes that must be atomic fit it, and it holds a connection
only for the time the server takes.

An interactive transaction (`begin`, then reads and writes with code
between them, then `commit`) holds one pooled connection, and the row
locks it took, for as long as the guest takes. Inside an event that can
be up to 30 s, including time spent waiting on `actors.call` or outbound
HTTP. A pool of 5 per node could be held by five slow events. So:

- **It comes after `batch`**, in its own slice, if apps show they need it.
  (Built in 0.15.0 as below, with these additions: while the event holds
  a transaction its plain `query`, `exec` and `batch` on that binding are
  `not-allowed`, since they would wait on a connection the event keeps; a
  binding lends at most `pool - 1` connections at once, one for a pool of
  1; through a pooler in transaction mode it is allowed, the pooler
  keeping one server session per transaction, and a rolled-back
  connection there is closed rather than reused without `DISCARD ALL`.)
- **One open transaction per event** (across bindings): a second `begin`
  is `not-allowed`, which also rules out an event deadlocking itself on
  two connections of one pool.
- **A transaction lives at most 5 s** from `begin` (a binding setting,
  `transaction-timeout-ms`, at most 10 s). Past it the host rolls back,
  returns the connection, and every later call on it fails with
  `timeout`.
- **Dropped without `commit`**, or still open when the event ends or
  traps, it is rolled back, like an open SQLite transaction.
- **A commit whose answer is lost** returns `unknown-outcome`: the
  transaction may be kept.
- While it is open, the actor may still call other actors. If one of
  them waits on a lock the transaction holds, it waits until the
  transaction ends or the timeout: bounded, and the docs say to keep
  transactions free of calls.

### 7. Pools

- **One pool per node, per app, per binding.** Connections are opened on
  first use, at most `pool` at once (default 5, at most 32 per binding
  on a node, a built-in bound with no flag), and closed after 60 s
  idle, so a quiet cluster holds none. A binding's pool is the app's
  alone: no connection, pool or URL is ever shared between two apps,
  even when their bindings have the same name and the same URL.
- **What the database sees.** The connections the nodes hold open for
  calls are at most **nodes × `pool`** per binding. That is not a bound
  on the database's backends. A statement the host gave up on can go on
  running after its connection is closed, and the cancel has no
  acknowledgement; during a rotation the old and the new pool overlap
  (below), so up to 2 × nodes × `pool` (until 0.16: see "Amendment of
  2026-12-15"); and a node the cluster no longer
  counts (partitioned, frozen) may still hold its connections. The
  server-side timeouts and the `closing` state below shorten those
  windows; they do not close them. **A hard ceiling is admission control
  at the database or in front of it**: the role's `CONNECTION LIMIT`, or
  a pooler's limit (PgBouncer, Neon's, Supavisor). The guide says so,
  and says to size the limit above 2 × nodes × `pool`.
- **The server enforces timeouts too, as a safeguard.** Every connection
  is opened with `statement_timeout` set to the node's largest call
  timeout plus one second, and `idle_in_transaction_session_timeout` to
  the transaction limit, as startup parameters, so `DISCARD ALL` returns
  to them. What they are: `statement_timeout` aborts a statement, not
  the session; `idle_in_transaction_session_timeout` measures
  inactivity, not a transaction's whole life. So a node that stops
  (killed, frozen, partitioned) leaves no single statement running past
  the first and no transaction idle past the second, and nothing more is
  promised. A guest can change both for the rest of its own call with
  `set_config`. That is **not refused**: a check of the SQL text cannot
  see it (as for session state, below), so it is documented as the app's
  own risk, the reset after the call undoes it for the next caller, and
  the ceiling above is what holds regardless. Through a pooler that
  refuses startup parameters, the operator sets both on the database
  role; the guide says so.
- **A slot is freed when the server is likely done, not when the host
  gives up.** After a timeout or a stopped event the host sends the
  cancel, closes the connection, and keeps the slot counted as `closing`
  until the cancel connection has been answered or `statement_timeout`
  has passed, whichever is first. It keeps a node from opening a new
  connection for every statement it abandons; it is accounting, not
  proof that the backend is gone. Redis has no cancel and no server-side
  statement timeout: a connection closed while its command may still run
  (a timeout, a stopped event, a pipeline or a block whose answers passed
  a cap) keeps its slot `closing` for a fixed 2 s, and one the server
  closed, or whose single command's answer passed a cap (the server had
  finished it), frees its slot at once (0.14.0). Holding it for the
  largest call timeout instead would lock a pool for half a minute after
  a two-second stall.
- **No class takes the whole pool.** When a binding lists more than one
  class, each class (the front is one) may hold at most `pool − 1`
  connections at once. A call waits for a connection at most 1 s, or its
  own timeout if shorter, and at most 4 × `pool` calls wait per binding;
  past either it fails with `unavailable("pool busy")`. A front that
  calls a connector should carry an ingress rate limit (ADR 0036), since
  it is reachable without credentials; the guide says so.
- **The host never sends a statement twice.** A connection is checked
  when it leaves the pool only by its state (not closed, no unread
  bytes). A failure is `unavailable` only when no byte of the call can
  have left the node (no connection, the connect failed); once a byte
  may have left, a transport failure is `unknown-outcome`. A retry is
  always the guest's decision.
- **After a failed connect** the binding waits before the next attempt
  (100 ms doubling to 10 s, reset by a success), and one attempt at a
  time runs per binding while it is failing. Calls in between fail at
  once with `unavailable`. An authentication failure is logged once per
  change of URL, not per call.
- **`batch` commits only after its answers fit.** The host sends
  `BEGIN`, the statements and a sync, reads every outcome under the
  caps, and only then sends `COMMIT`. Over a cap or on any error it
  sends nothing more and closes the connection, so the server rolls
  back. `query` and `exec` are single statements in their own implicit
  transaction: an answer over a cap does not undo them, and whether the
  server committed before the host saw the cap passed is not something
  the host controls, so what the statement changed may have been kept.
  A statement whose rows must not be lost with its write goes in a
  `batch` of one, which is the way to ask for a rollback on an
  oversized answer.
- **A connection is reset before reuse**: for Postgres, `DISCARD ALL`
  (which also releases session advisory locks) before it returns to the
  pool, after every call. A check of the SQL text cannot tell which calls
  change session state (`SELECT set_config(...)`,
  `SELECT pg_advisory_lock(...)` look like any query), so the reset is
  unconditional: one more round trip per call, pipelined with the
  call's own messages where the driver allows. Session state never passes
  from one actor to another. For Redis, nothing a caller may send changes
  the session, since `SELECT`, `CLIENT` and `HELLO` are refused. A connection whose call failed in a
  way that leaves it unknown (a timeout, a cancel, a protocol error) is
  closed, never reused.
- **A secrets change** that changes a binding's URL builds a new pool.
  The old one takes no new call, closes its idle connections at once,
  finishes the calls it is running and closes; until then the two pools
  overlap. A change that leaves the URL the same touches nothing.
  Removing the URL closes the pool the same way, and calls then fail
  with `not-allowed`. Nodes follow secrets a few seconds apart
  (ADR 0016), so both credentials must be valid during a rotation:
  create the new role or password, set the URL, wait until
  `wasmkeep_connect_connects_total` shows every node on it, then revoke
  the old one. A node that cannot read the bucket keeps the URL it has.
  A URL from a node file changes only at restart. A restore that brings
  back the app's secrets (ADR 0033) brings back the URL of that time. A
  deploy that changes `pool` or `classes` takes effect at the next
  event, as access rules do.
- **When a binding goes away.** A node that sees the app's tombstone
  (ADR 0028) stops taking events, cancels the calls in flight as a
  stopped event does (they end as `unknown-outcome` or `timeout`) and
  closes every pool of the app before it stops being live. A deploy
  without the binding closes its pool once the events started under the
  previous version have ended. A class removed from `classes` is refused
  from its next call, including inside a running event. Deleting an app
  deletes its sealed URL with its other secrets and touches nothing in
  the external database. An app recreated under the same name starts
  with no URL.
- **Reads can be stale** to the actor's own state, and to each other
  across connections: a read on one connection does not see a write
  still in flight on another. Replicas and read-your-writes across
  bindings are the database's business.

### 8. Limits

Per call, enforced by the host while it reads the answer:

| Limit | Default | Over it |
| --- | --- | --- |
| Rows in an answer | 10,000 | `too-large`; the host stops reading, sends the cancel and closes the connection (what is kept: section 7) |
| Bytes in an answer | 8 MiB | The same |
| Request (SQL, parameters, commands) | 4 MiB | `too-large`, nothing sent |
| Statements in a `batch`, commands in a `pipeline` or `atomic` | 100 | `too-large`, nothing sent |
| Timeout | 5 s (Postgres, MySQL), 2 s (Redis, NATS) | `timeout` |
| Calls in flight per node, all bindings | 256 | `unavailable("node busy")` |

Bindings may lower the row and byte caps (`max-rows`, `max-bytes` in the
`[connections]` table), not raise them past the defaults, which keep an
answer within what one call to an actor carries (16 MB). Decoding rows is
host work not charged to any CPU budget, as for outbound HTTP; the caps
are what bound it.

The calls-in-flight budget is the connectors' own, separate from
outbound HTTP's, and a call counts from the moment it asks for a
connection until its answer is read. In a process that runs several apps
it is divided as ADR 0038 divides every shared budget: each app has an
equal part, half of it a floor never lent. Pool connections count in the
descriptor budget of ADR 0037: bindings × the per-binding bound (32)
per app, reserved at start.

### 9. Security

- **The host parses the URL itself, with a closed grammar, and the
  driver never sees it.** `postgres://` or `postgresql://`, one user, one
  password, exactly one host (a name or an IP literal; from 0.15, up to
  eight: see "Amendment of 2026-12-12"), an optional port,
  one database, and only these parameters: `sslmode` (`disable`,
  `require`, `verify-ca`, `verify-full`; all but `disable` mean
  `verify-full`), `application_name`, `connect_timeout`. Anything else is
  refused when the secret is set and again when the node opens it:
  several hosts, `host` or `hostaddr` as a parameter, a path as host (a
  Unix socket), `options`, `sslrootcert`, `sslcert`, `sslkey`, `service`,
  `passfile`, `target_session_attrs`, an unknown parameter, or a NUL or
  control character in any part after percent-decoding. The refusal
  names the binding and the reason, never a part of the URL. The driver
  receives the user, password and database as values and a socket the
  host connected, never a host name and never the string. The cancel
  request of section 5 is a second connection: it goes to the address
  the first one was checked for, with the same TLS and the same name,
  and is not resolved again. Since 0.16 it (and MySQL's `KILL QUERY`
  session) is dialled through the policy again, which checks that
  address as it checks every other: every socket a connector opens
  goes through the policy by construction.
- **Connections have their own allowlist.** A connector reaches public
  addresses, and the private ones the operator names with
  `--allow-connection RANGE[:PORT]` (per app in the node file).
  `--allow-outbound` is not consulted: opening the database's subnet
  does not open it to guests' HTTP requests, and an HTTP range does not
  become reachable by a binding. The host resolves the name itself,
  keeps the allowed addresses and connects to the checked one, on every
  connect including reconnects, as `egress.rs` does for HTTP. The
  blocked-ports list of outbound HTTP applies to connectors too (no
  default port of a supported kind is on it); `--allow-outbound-port`
  lifts it as for HTTP. Whoever sets the app's secrets therefore cannot
  point a binding at the node's metadata endpoint, at another node, or
  at a mail relay.
- **TLS is verified by default**, against the host name in the URL and
  the built-in roots plus `--outbound-ca`. Whatever the URL asks, a
  weaker mode (`sslmode=require`, `prefer`, `allow`) is treated as
  `verify-full`. Plain TCP (`sslmode=disable`, `redis://`, `nats://`
  without TLS) is accepted only to an address inside an
  `--allow-connection` range: a private network the operator opened,
  never the internet. On a plain connection the host answers only
  SCRAM-SHA-256: a server that asks for a cleartext or MD5 password is
  refused (`unavailable`), so the password is never given to whatever
  answers at that address. Over verified TLS, cleartext and SCRAM are
  accepted.
- **The password stays in the node.** The URL is opened only by the
  connector. It is not in `env.get`, in any log line, metric, trace
  attribute (ADR 0044: a connector span carries the binding, the kind,
  the outcome and the duration, never SQL, a parameter or a server
  message), error, `wasmkeep secrets` output or export (since
  2026-12-18, a SQL server's error text is logged as the server wrote
  it: one that reflects the password puts it in the log; see the
  amendment of that date). A backup copies
  the sealed set, never the key (ADR 0033). An error while connecting
  reaches the guest as `unavailable` with one fixed text, whatever the
  cause, so a binding cannot be used to learn which internal names and
  ports answer. The cause (refused by policy, TLS, authentication) and
  the host go to the operator's log and to
  `wasmkeep_connect_connects_total` only. The guest can still learn what
  SQL tells any client: its user, the database name and the server's
  address. A SQL error's message and detail go to the guest as the
  server sent them and are never logged by the host, since they quote
  row values. (Since 2026-12-18 the reverse: the guest gets the codes
  and the node's text, the node's log the server's text; see the
  amendment of that date.) Metrics carry a `binding` label only for bindings the
  deployed version declares; a call naming any other is counted under
  one fixed label.
- **SQL comes from code, never from a client**, as in ADR 0029: the
  connector runs what the guest sends, with the database user's rights.
  Give each binding a database user of its own, with only the rights its
  classes need and without `pg_signal_backend`: a role can end its own
  other sessions with `pg_terminate_backend`, which turns other callers'
  calls of the same binding into `unknown-outcome`.
- **Anyone who can deploy the app** can use its bindings from any listed
  class, and change which classes are listed. Anyone who can set its
  secrets can point a binding anywhere the connection allowlist permits. Neither
  can read a URL back with `wasmkeep secrets` (values are never printed).

### 10. Failure model

These are the semantics to state plainly in the guide:

- **Outside WasmKeep's durability.** A write to an external database is
  durable when that database says so. It is not part of the actor's
  SQLite transaction, is not undone when the actor's event fails or its
  transaction rolls back, and is not replicated or restored by WasmKeep.
  A restore of the bucket from a backup does not bring an external
  database back to the same moment.
- **No two-phase commit.** Nothing makes an actor's SQLite write and an
  external write happen together. Either can land without the other.
- **At least once.** An event can run again: a client retries a `503`
  that may have run ([failover](../operate/failover-and-scaling.md#what-callers-see)),
  an alarm is retried until it succeeds
  ([alarms](../build/concepts.md#alarms)), a workflow step is retried
  ([workflows](../build/workflows.md#the-two-rules)), and after a node dies its
  actor's event may run again on another node. Its external writes then
  happen again. They need an **idempotency key**: a unique column and
  `INSERT ... ON CONFLICT DO NOTHING` in Postgres, `SET key value NX` in
  Redis, a `Nats-Msg-Id` header within the stream's duplicate window in
  JetStream. A workflow's `step_keyed` already hands out such keys.
- **No fencing.** After a node loses its hold, an event still running
  there can write to the external database while the actor already runs
  on another node (section 5). For writes where that matters, the
  database must decide: a version column compared in the `UPDATE`, or a
  row the actor owns written only with the key of the event.
- **The actor's state can go back; the database does not.** After a
  whole-app or single-actor restore (ADR 0033), and in a `peer-held`
  class after a double failure the operator accepted with
  `actor accept-loss` (ADR 0046), the actor restarts from an earlier
  state while every external write it made since then stays. Three rules
  follow. An idempotency key must not come from a counter in the actor's
  database, which would be issued again for a different write and
  silently dropped by `ON CONFLICT DO NOTHING`: derive it from the
  caller's request, or generate it randomly and store it with the
  intent. The database must keep keys at least as long as the oldest
  backup that may be restored. And in a `peer-held` class the intent is
  recorded with `exec-durable` followed by `storage.flush` before the
  send when the external write must never be ahead of the bucket;
  without the flush the pattern holds through one failure, not two.
- **Unknown outcomes are real.** `timeout`, `unknown-outcome` and, for a
  single `query`, `too-large` on the answer mean that what the statement
  changes may have been kept. The host never sends a statement again
  (section 7). Retry only with an idempotency key.
- **Reads can be stale** relative to the actor's own state: the actor's
  SQLite and the external database are two systems, with no snapshot
  across them.

The pattern the guide teaches for a write that must follow the actor's
state: record the intent in the actor's SQLite with `exec-durable` (and
`storage.flush` in a `peer-held` class, above), with its key, in the
event that decides it; send it from `on-alarm`, keyed;
mark it sent. A failure anywhere repeats a keyed send, never loses one.

### 11. Metrics

With `tenant` and `app`, like the other series of an app's work:

- `wasmkeep_connect_calls_total{binding,kind,outcome}`: `ok`, `error`
  (the server answered an error), `not_allowed`, `unavailable`,
  `timeout`, `unknown_outcome`, `too_large`.
- `wasmkeep_connect_call_seconds{binding,kind}`: a histogram, checkout
  included.
- `wasmkeep_connect_pool_connections{binding,state}`: `idle`, `in_use`,
  `closing` (section 7).
- `wasmkeep_connect_pool_wait_seconds{binding}`: time waiting for a
  connection.
- `wasmkeep_connect_connects_total{binding,outcome}`: `ok`, `refused`
  (the connection allowlist), `tls`, `auth`, `failed`.

A `binding` label is one the deployed version declares, or one fixed
label for every other name a guest passes (section 9).

### 12. Where the code goes

The WIT in `crates/wasmkeep-wit` first (and its copies). The runtime
declares the host functions and calls a trait for the work, as it does
for outbound HTTP; the connectors live in `wasmkeep-server`
(`connect/`, beside `egress.rs`), since `wasmkeep-runtime` never imports
`tokio::net`. The pool is the node's, shared by every instance of the
app. Driver crates (`tokio-postgres`, a Redis client, a MySQL client, a
NATS client) are new dependencies, each justified in its PR; the
connection allowlist decides the address before the driver connects, so
the driver is given a connected, checked socket rather than a host name
(section 9).

### 13. SDKs

Rust and TypeScript first, as for the database client of ADR 0029, with
the same verbs:

```rust
use wasmkeep_sdk::{pg, params};

let rows = pg::query("main", "SELECT id, total FROM orders WHERE customer = $1", &params![customer])?;
pg::batch("main", &[
    pg::exec_stmt("INSERT INTO orders (key, customer, total) VALUES ($1, $2, $3) ON CONFLICT (key) DO NOTHING",
                  &params![key, customer, total]),
    pg::exec_stmt("UPDATE customers SET orders = orders + 1 WHERE id = $1", &params![customer]),
])?;
```

```ts
import { pg, redis } from "@wasmkeep/sdk";

const rows = pg.query("main", "SELECT id, total FROM orders WHERE customer = $1", [customer]);
redis.command("cache", ["SET", `session:${id}`, token, "EX", "3600"]);
```

Rows come back as arrays with named columns, as in ADR 0029; values map
to the language's types (`bigint` for `int64` in TypeScript). The other
SDKs follow; the API reference test lists them as missing until then.

### 14. `wasi:sockets` later, per class

Weighed honestly: wasmCloud 2 and Cloudflare Workers both give guests TCP
behind a policy, and Rust can now drive it. It would reach any protocol
without a connector per protocol, and let unmodified Rust drivers run.
Against it, in WasmKeep: a connection lives in one instance and dies at
hibernation, trap or move; the credentials are in the guest; the
connections multiply with resident actors; and TypeScript, the default
second language, has no driver to use it. It may come later for
protocols with no connector, **per class, behind an explicit grant** in
the project file (`sockets = ["tcp"]` with destinations only within the
node's egress policy, or only to an operator-run proxy), and only with
the same resolve-check-connect the egress policy does. Not before WASI
0.3 is linked: its sockets differ from 0.2's, and the host would carry
both otherwise.

### 15. Compatibility

- **A capability word, `connect`, and the floor of the version that
  introduces it.** A node announces `connect` in its heartbeat once it
  reads manifest 10, opens a secrets set with a `_connection` scope and
  links `wasmkeep:connect`. Three things are written only when the app's
  upgrade floor (ADR 0043) is at that version *and* every live node of
  the app announces the word: a version whose manifest has a
  `connection` line (manifest 10, a row of the gate table); a secrets
  set that gains its first `_connection` entry (a row of the gate table
  too, named for the scope, since the set has no header of its own); and
  a version in which a component imports `wasmkeep:connect` (below). The
  floor is what keeps out a node of the previous version that starts
  after the write: without it such a node reads a set it cannot open,
  refuses every event and drains.
- **Manifest 10's words depend on its content.** It needs `connect` and
  the words of manifest 8. It needs `witness` only if the version also
  has a `writes <class> peer-held` line, as manifest 9 does. A node run
  without the witness capability therefore does not block a version that
  has connections and no `peer-held` class. The check is a function of
  the manifest, as the `peer-held` check is, not a fixed list on the
  row.
- **The secrets check, exactly.** `secrets set`, `set --file`, `unset`
  and `reset` refuse a resulting set with a `_connection` entry when the
  set before had none and the floor or a live node lacks the word. Every
  live node counts, including one run without the app's secrets, since
  it still has to read manifest 10. There is no `--force`: as ADR 0023
  found for `_front`, one entry an older node cannot check makes it fail
  to open the whole set, refuse every event and drain. A set that
  already has an entry is not refused, as for `_front`: refusing would
  only block a repair. A whole-app restore that brings such a set, or
  manifest 10, passes the same check.
- **The import is gated at deploy.** A component that imports nothing
  from `wasmkeep:connect` links as before. A deploy in which any class
  or the front imports an interface of the package is refused while the
  floor or a live node lacks `connect`, whether or not the version
  declares a connection: the import check that covers `storage.flush`
  and the files interface learns this package. An older node is never
  left to discover the import at link time.
- **Later interfaces bring their own words** (section 4), each gated the
  same way.

## Consequences

- An app reaches a self-hosted or managed PostgreSQL or Valkey, and
  later MySQL and NATS, from any SDK that binds the interface, with no
  credential in its code and one pool per node instead of one connection
  per actor.
- The operator's connection allowlist is the ceiling for every
  connection: opening a private database means naming its range with
  `--allow-connection`, which opens nothing to guests' HTTP requests.
- The guide states what WasmKeep does not do for those writes: no
  durability of its own, no transaction with the actor's state, at least
  once, no fencing. Apps write keyed, idempotent external writes, and
  the SDK patterns (alarms, workflows) are how they retry.
- A new secrets scope, a new manifest line and a new import are
  compatibility points, gated by the floor and the capability word
  `connect` (section 15).
- Driver dependencies enter `wasmkeep-server`, one per protocol, each
  with its own release cadence and security advisories to follow.
- The nodes hold at most nodes × `pool` connections per binding for
  calls, twice that during a rotation, and the database can run more
  backends than that for a while (section 7). A hard ceiling is the
  database's or a pooler's, and the guide must say it.
- A single statement whose answer passes a cap, or whose connection
  breaks, may have been kept; only `batch` promises all or nothing.

## Alternatives

- **HTTP only.** No platform change, and enough for managed services
  built for serverless. It leaves out every self-hosted database and
  broker, interactive Postgres transactions, Valkey and NATS, and SDKs
  other than JavaScript (the vendors' HTTP protocols are documented as
  drivers, not APIs). It also keeps every credential in the guest. Kept
  as the general path (section 1), not as the only one.
- **`wasi:sockets` for every actor.** Section 14: connections that die
  with the instance, one per resident actor, credentials in the guest,
  no driver for TypeScript. Possible later per class.
- **A sidecar proxy run by the operator**: PostgREST in front of
  Postgres, an HTTP gateway for Redis or NATS, reached with outbound HTTP
  and `--allow-outbound`. It works today, with no change, and is what the
  guide recommends until connectors ship. Against it as the answer: one
  more service to run, secure and pool; another hop; a different API per
  gateway (no SQL through PostgREST); and the gateway's token still in
  the guest.
- **Guest-supplied addresses, as in Spin.** Simpler to configure, but
  the guest holds the credentials and an allowlist of hosts is the only
  check. wasmCloud 2, by default, refuses connection addresses and
  credentials supplied by a workload.
- **One connection per actor, kept by the host across events.** It
  solves hibernation but not the count (a thousand actors, a thousand
  connections), and a move to another node still breaks it.
- **Standard interfaces only** (`wasi:keyvalue`, `wasi:messaging`,
  `wasi-sql`). Portable, but SQL is at phase 1, key-value
  covers a fraction of Redis, and messaging is at phase 2. A shim over the connectors is
  left open (Not decided here).
- **The database kept by one actor (ADR 0029) for everything.** It is the
  answer for the app's own shared tables, not for a database other
  systems use, larger than 1 GB, or with many writers at once.

## Not decided here

- **NATS subscribe, and Redis or Postgres notifications.** Messages that
  wake actors need a consumer on the node: which node consumes (one per
  cluster, by lease, or each node a share), how a message maps to an
  actor address, delivery as a new kind of event, acknowledgement after
  the event succeeds (JetStream's ack, at least once), redelivery,
  ordering per actor, backpressure into hibernated actors. A design of
  its own, after publish.
- **An allowlist of hosts in the project file** (`hosts = ["*.neon.tech"]`),
  checked against the URL. Left out because it is environment-specific
  and checked by the people who set the URL; reconsider if someone other
  than the app's owner sets its secrets.
- **Exposing the hold's generation** (ADR 0020) to guests, so an app can
  fence its own external writes with it (`WHERE generation <= $1`).
- **Arrays, composite types, ranges** in the Postgres value type, and
  streamed rows past the caps.
- **A Spin-compatible WIT** (`spin:postgres`, `spin:redis`) as a shim
  over the connectors, for components written for Spin. Its `open` takes
  an address the guest holds; the shim would have to map it to a
  binding.
- **`wasi:keyvalue`** (phase 2) over a Redis binding, for portability of
  simple get, set and compare-and-swap.
- **Kafka, AMQP, MongoDB** and other protocols: by demand, as connectors
  or as sockets (section 14).
- Redis Cluster and Sentinel, Postgres read replicas, and failover
  between several URLs of one binding.

## Tests (to build)

- **Local services in CI.** A job with a PostgreSQL and a Valkey service
  container, and later MySQL and NATS. The tests read
  `WASMKEEP_TEST_POSTGRES_URL` and `WASMKEEP_TEST_REDIS_URL`;
  `./scripts/check.sh --connect` starts the containers with Docker when
  it is installed and the variables are not set, and is skipped with a
  note otherwise, like `--s3` with moto.
- **Postgres** (`tests/connect_postgres.rs`): every value type in and
  out, `NULL` in every type, `numeric` and `timestamptz` exact; SQLSTATE
  on a unique violation; a batch rolled back whole at its third
  statement; `BEGIN`, `SET`, `LISTEN` refused; the row and byte caps
  cancel the statement; a timeout cancels it (`pg_stat_activity` shows
  it gone); `SET LOCAL` does not leak to the next caller; a session
  advisory lock taken in a call is gone at the next one (against
  PostgreSQL directly: behind a transaction-mode pooler the reset
  reaches the pooler's connection, and the test means nothing).
  `too-large` on a single `INSERT … RETURNING` reports the row as
  possibly kept, and the same statement in a `batch` of one leaves no
  row; a `query` on a connection the server closed is never run twice;
  after a timeout, the slot is `closing` and the backend is gone within
  `statement_timeout`; a call that lifts `statement_timeout` with
  `set_config` does not change it for the next caller.
- **Redis** (`tests/connect_redis.rs`): a command, a pipeline with an
  error in the middle, `atomic`, a nested reply (`XRANGE`) rebuilt by both
  SDKs, every refused command.
- **Pools**: reuse within the cap, `pool busy` past it, idle close,
  a new pool after a secrets change while calls run on the old one; one
  class cannot hold the whole pool of a binding it shares; the backoff
  after a failed connect; two apps with the same binding name and URL
  never share a connection; the pools closed on an app's tombstone.
- **Policy**: a URL to `127.0.0.1` or `169.254.169.254` refused; a
  private address allowed only with `--allow-connection`, and not with
  `--allow-outbound`; a range opened for connections not reachable by
  outbound HTTP; a blocked port refused; a URL with `?host=`,
  `?hostaddr=`, two hosts, a socket path, `options` or an unknown
  parameter refused; the cancel connecting to the checked address;
  `sslmode=disable` to a public address refused; a cleartext or MD5
  password request on a plain connection refused; a certificate for
  another name refused; `--outbound-ca` trusted; a class not listed
  refused; one error text for every connect failure; the URL in no log
  line, metric, trace or error (a test greps them for the password and
  the user).
- **Failures**: a proxy in the test that cuts the connection after the
  commit is sent (`unknown-outcome`), before the statement (`unavailable`),
  and stalls (`timeout`); the database down at the first call.
- **Cluster** (`tests/cluster/connect.rs`): a node killed mid-event, the
  event run again on another node, and the keyed write landing once.
- **SDKs**: Rust and TypeScript against the same fixtures; the examples
  `examples/pg` and `examples/ts-pg` built in CI.
- **Simulation**: the two-versions simulation gains a node of the
  previous version that refuses manifest 10; cases: a connections
  deploy, a deploy of a component importing the package, and a
  `_connection` secrets write refused beside it and before the
  finalize, accepted after; a node without the witness capability not
  blocking a version with connections and no `peer-held` class. The
  connector's calls add no `sim/` case: nothing in leases or replication
  changes, and the failure model is that of outbound HTTP.

## Build questions

Not design questions: points the text leaves to the build, each to be
answered in the pull request that first touches it, before the code
that depends on it.

For the bindings, the scope and the word:

1. The gate-table rows: manifest 10 with its content-dependent words,
   and the row for the `_connection` scope, which has no header.
2. Whether the URL grammar is checked at `secrets set`, which needs one
   parser shared by the CLI and the server.
3. The refusal text for a `kind` the build does not carry yet.
4. `--allow-connection` and `connection` in the node file with several
   apps, and what `wasmkeep dev` allows by default (a local database
   over plain TCP).

For the package and the pool:

1. **Result format.** `tokio-postgres` asks for binary results, so
   `other(oid, text)` and "types without a case travel as their text
   form" cannot come from its row API as it is. Either the connector
   drives the protocol crate itself with text results for those
   columns, or `other` carries the raw bytes; the WIT is fixed after
   this answer, not before.
2. **Parameter types.** Unnamed statements need a type per parameter:
   the OID sent for each `value` case, `null` included, and `text`
   declared as `text` so that `$1::inet` is a cast.
3. **Where the caps are enforced**: under the driver's row decoding, so
   that 8 MiB bounds what the node buffered and not only what it
   decoded.
4. **TLS for the driver**: an adapter over the node's rustls
   configuration, as new code or a new dependency, justified either
   way.
5. **SCRAM only on a plain connection**: whether the driver can refuse
   a cleartext or MD5 request, or the connector must read the
   authentication request itself.
6. **Startup parameters through poolers**: which of them accept
   `statement_timeout` and `idle_in_transaction_session_timeout` at
   startup, and the fallback when one does not.
7. The `closing` state: how the slot learns that the cancel connection
   was answered.
8. The calls-in-flight budget's division per app, in the code that
   divides the other shared budgets.

## Plan

| Slice | Size |
| --- | --- |
| This record | S |
| Adversarial review of the security and failure sections (done, 2026-12-02) | S |
| `[connections]`, the `_connection` secrets scope, the capability word, the import gate | M |
| WIT `wasmkeep:connect`, Postgres `query`, `exec`, `batch`, the pool, the connection allowlist, metrics | L |
| Rust and TypeScript SDK functions, the examples, the guide | M |
| CI services, `check.sh --connect` | S |
| Redis and Valkey | M |
| Postgres transactions across calls | M |
| MySQL | M |
| NATS publish and request | M |

## Amendment of 2026-12-12: several hosts in one URL

Section 9 allowed exactly one host. From 0.15 a URL may list up to eight
(`host1:5432,host2:5432`, the same syntax for every kind), so a binding
can follow a primary that moves, or reach a cluster whose nodes it learns
from its first answer.

- **The grammar.** Each entry is a name or an IP literal (IPv6 in
  brackets) with its own optional port, the kind's default otherwise. An
  empty entry, the same host and port twice, or more than eight are
  refused. Everything else in section 9 is unchanged: `host` and
  `hostaddr` as parameters, a Unix socket and `target_session_attrs` stay
  refused.
- **Where a connection goes is the kind's.** The pool asks the binding's
  kind which endpoints a new connection may go to, in order, whether the
  one it opened is the right one, and whether an idle connection still
  serves a call. The kinds of 0.14 keep their behaviour: the hosts in
  order, the first that opens. A kind may also name endpoints its server
  told it of (a cluster's shards); the pool holds connections to every
  endpoint under the binding's one `pool` bound.
- **Every address is checked.** A kind names endpoints and never opens a
  socket. The pool opens each connection through the connection policy,
  which resolves the endpoint's name itself and checks every address it
  connects to, whether the endpoint came from the URL or from a server.
  TLS is verified against the name of the endpoint connected to. A host
  of the list is never told to the guest, logged or counted.
- **The gate.** A node of 0.14 refuses such a URL when it opens the
  binding: the secrets set still opens, and that binding's calls fail
  with `not-allowed` on that node only. `wasmkeep secrets set` and
  `reset` therefore write a URL of several hosts only when the app's
  floor is at 0.15 and every live node of the app runs 0.15 and announces
  `connect` (`upgrade::CONNECTION_HOSTS`, ADR 0043). A node's own URL
  file is read by that node alone and is not gated.
- **PostgreSQL's choice.** With several hosts, a binding keeps a session
  only on a server that takes writes (libpq's
  `target_session_attrs=read-write`, judged at the handshake from the
  startup parameters or one query); an idle session whose server stopped
  taking writes is closed. Two keys join the connection line, gated as
  `connection keys` (floor at 0.15): `read-only` (a standby preferred,
  `exec` and `batch` refused before anything is sent, every `query`
  read-only on the server) and `pooler=transaction` (no `DISCARD ALL`
  between calls, so section 7's reset does not hold through it, and only
  the startup parameters a pooler passes). The failure model of section
  10 is unchanged: a call cut by a failover is `unknown-outcome` once a
  byte left, `unavailable` otherwise.
- **Redis's choice: one server, a cluster, or Sentinel.** A third key
  joins a redis line under the same gate: `mode=cluster` (the hosts are
  seeds, each command goes to its slot's primary), or `mode=sentinel`
  followed by `master=<name>` (the hosts are sentinels; the name is 1 to
  64 letters, digits, `.`, `_` or `-`). In sentinel mode the node asks the
  sentinels in order for the primary's address, with the URL's
  credentials (a sentinel without a password is asked without one) and
  TLS, and checks that address against the policy before anything is
  sent to it: an address outside it is never followed, and a call whose
  sentinels name only such addresses is `not-allowed`. A connection is
  kept only on a server that answers `ROLE` as a primary, asked again on
  reuse after a second; one that meets `READONLY` is closed, never
  reused, and a command is never sent again because of it (a script's
  error can read the same after it wrote). The sentinels are asked again
  after trouble and every two seconds while calls come, so the binding
  follows a failover without a restart. Sentinel's replication is
  asynchronous: a write the old primary acknowledged after its replica
  stopped following it is lost by the server, whatever the client; the
  node bounds how long it keeps writing to an old primary, nothing more.

## Amendment of 2026-12-12: a breaker per binding, and more metrics

Section 7's backoff after a failed connect stays. On top of it, from
0.15, each node keeps a circuit breaker per binding (per pool: a new URL
or manifest line starts closed). After 5 failures in a row to reach the
server, the binding answers `unavailable("pool busy")` at once, dialling
and sending nothing, idle connections included, for 1 s; then one call
goes through, and the pause doubles up to 30 s while that call fails.
Any answer from the server closes it. A failure is a connect that failed
(`failed`, not `refused`, `tls` or `auth`), a call sent whose server sent
nothing back for at least a second before its own timeout ended it (not
the event's deadline); nothing else counts, so neither a guest's short
timeouts, nor its event's end, nor its errors open it. `begin` goes through it
as a call does. Its answers are the binding's, never the node's: an
actor's `503` for them carries the actor's own header and no peer is
suspected. Section 11 gains, per binding and never with a host:
`wasmkeep_connect_errors_total{binding,kind,error}` (the failure's kind),
`wasmkeep_connect_failovers_total{binding,change}`,
`wasmkeep_connect_breaker_state{binding}`,
`wasmkeep_connect_breaker_trips_total{binding}`, and for section 6
`wasmkeep_connect_lent_connections{binding}`,
`wasmkeep_connect_begin_wait_seconds{binding}` and
`wasmkeep_connect_rollbacks_total{binding,reason}`. Not gated: nothing
of it is written or read by another node.

## Amendment of 2026-12-15: one count per binding across pool generations

Built in `0.16` (#595). A binding's bound counts the connections of every
pool generation together: a new URL, a changed `pool` or changed keys
build a new pool as before, and the one before still finishes its calls,
but the two share one count of connections (idle, in use and `closing`)
and of each class's slots, so the new pool opens a connection only as the
old one closes one. During a rotation the nodes hold at most nodes ×
`pool`, not twice that; calls may wait, or answer `pool busy`, while the
calls on the old URL end. The count outlives a binding that leaves the
version while its calls run. A connection leaves the count only once it
is closed, an idle one reaped after 60 s included, so a checkout never
takes the slot of a socket still open. The guides size the database's
limit above nodes × `pool`.

## Amendment of 2026-12-15: pool follow-ups

Built in `0.16`.

- **Connections across endpoints (#662).** The pool full, a call whose
  endpoint (a cluster's primary) has no idle connection waits for one of
  its own in use instead of closing another endpoint's idle connection
  for a new one. It closes one only when its endpoint has none (in use or
  opening), when that idle connection has served nothing for 250 ms, or,
  once the call has waited 500 ms (half its wait if shorter), when that
  connection's endpoint keeps another. Steady calls over every primary
  keep their connections; a pool smaller than the calls in flight still
  moves a spare connection now and then. The bound is unchanged. A
  connect in progress is not waited for (a primary that never answers
  holds no queue; changed by the amendment of 2026-12-29), and a call whose connect could not start now (the
  backoff, or another attempt under way) closes nothing. So `pool` is
  sized at least to the primaries plus the calls in flight wanted: a
  call to a primary whose only connection is held by a slow call can
  otherwise answer `pool busy`.
- **The breaker's probe (#637)** is not held back by the connect backoff
  of section 7, once per opening of the breaker: the breaker lets one
  call through at a time already, and its pause is the wait. A probe
  whose connect fails without a verdict (a login, TLS or the allowlist
  refused it) leaves the next probes to the backoff, so a rotated
  password is never retried at the app's call rate. The two schedules
  stay separate; the backoff still spaces the connects of a closed
  breaker.
- **An open breaker answers `unavailable("breaker open")` (#674)**, no
  longer `pool busy`, so a server that is down is told from a full pool.
  The node's per-binding limit is the built-in 32, not a flag.
- **Closing the app's connectors (#631)**, at its tombstone or when the
  node stops, ends the transactions across calls its pools lent at once,
  as section 7 says of calls in flight: rolled back, a statement running
  cancelled, its handle answering `not-allowed`. Pools retired by a new
  URL or a deploy without the binding still let a lent transaction run to
  its end or its timeout.
- **What a call answers (#608).** A batch whose `COMMIT` left and got no
  answer before its timeout answers `unknown-outcome` (it may have been
  kept), not `timeout`. A MySQL connection that breaks at a statement's
  prepare, before its execution left, answers `unavailable`.

## Amendment of 2026-12-15: where a binding's credentials may go

Built in `0.16` (#627). Section 9's connection allowlist is per node:
every binding of every app a node serves reaches the same ranges. A
binding whose servers name other servers (a Sentinel naming the primary,
a Redis cluster listing its nodes or redirecting a call, a multi-host
PostgreSQL or MySQL URL) therefore sends the URL's credentials to any
server inside those ranges that it is pointed at. A Sentinel that is
compromised or misconfigured could point a binding at another server of
the node's ranges, which would then receive the binding's password.

**The key.** A binding may state `allow-connection`, a list of 1 to 16
addresses or ranges with an optional port, in the forms of
`--allow-connection` (`10.0.1.0/24`, `10.0.2.7:26379`,
`[fd00::/8]:6379`), never a name:

```toml
[connections.cache]
kind = "redis"
classes = ["orders"]
mode = "sentinel"
master = "mymaster"
allow-connection = ["10.0.1.0/24", "10.0.2.7:26379"]
```

**What it means.** The binding's pool dials under the node's policy
narrowed to the list: an address is reached only when the node's policy
admits it *and* an entry of the binding holds it. It only ever narrows:
an entry opens no private range, no blocked port and no plain TCP the
node refuses. The narrowed policy is the pool's own, and every socket of
the binding is opened through it: the URL's hosts, each Sentinel (which
also receives the URL's credentials), the primary a Sentinel names, the
nodes of a Redis cluster's `CLUSTER SHARDS` or `CLUSTER SLOTS` answer and
of a `MOVED` or `ASK`, every host of a multi-host PostgreSQL or MySQL
URL, and the second connection of a PostgreSQL cancel or a MySQL `KILL
QUERY`, which is dialled through the policy it was checked under. NATS
servers named in `INFO` were never followed and still are not. A name is
resolved as before, and only its addresses inside both are kept. A
deploy that changes the list builds a new pool, so no connection, known
primary or checked cluster node of the old list is reused.

**What the list guarantees.** A server outside a binding's list never
receives a byte from that binding: the address is checked before the
socket opens.

**What a change of the list guarantees.** A followed version's bindings
are swapped in with the version, under the class lock. From then on,
under the old list: no new connection is opened, and the URL's
credentials are sent to no server (no `AUTH`, startup message, login or
`CONNECT`). A connect or handshake under way stops at its next check,
which is made before each address is dialled, when the socket opens,
and before the credentials are written; a socket that opened meanwhile
is closed unused. Idle connections close at once. A call already
running on a connection that had authenticated before the change may
finish, within its call timeout; its connection is then closed, never
reused. A transaction open across calls is ended: no further statement
is sent on it, and its connection is closed without `ROLLBACK` or a
cancel (the server rolls back; the handle answers `not-allowed`, counted
`closed`). A statement or `COMMIT` already being sent when the version
applies may reach the server and complete. Narrowing is therefore not an
emergency cut of traffic under way: to stop a server receiving anything
at once, close it off at the network or at the server.

The list applies to whichever URL the binding has
(the sealed secret, a node's own `--connection` value, a `[dev]
connections` file), and is distinct from the node file's per-app
`allow-connection`, which widens a node's policy for an app; the
binding's key can only narrow it.

**What a refused call answers.** `not-allowed`, naming the binding and
the key, never the address: `connection cache: a sentinel named a
primary outside the binding's allow-connection: nothing was sent to it`
(likewise for a host of the URL, a Sentinel of the URL, and a cluster
node). This departs from section 9's one fixed text for a connect that
failed, on purpose: the refusal is a setting of the app, not a state of
the network, and it happens before any socket opens, so it tells the
guest nothing about which addresses answer. The operator's log and
`wasmkeep_connect_connects_total` count it as `refused`, with the hint
that the binding's `allow-connection` refused it. It is not a server's
failure: the binding's breaker does not count it, and a call inside the
connect backoff that follows answers the same `not-allowed`. A URL host
outside the list beside one inside it that is down is an outage
(`unavailable`), not a refusal: the refusal is answered only when every
host tried was outside the list. A Sentinel outside the list is skipped;
the call is refused for it only when every Sentinel of the URL is
outside, so a known primary stands while an in-list Sentinel is briefly
silent.

**The manifest line.** `allow-connection=<a>,<b>` after the mode (and
`master`) and before `pool-total`, only when set, so a line without it
keeps its bytes and its version id. Each entry is written in one
spelling (what the node prints for it: `10.0.1.0/24`,
`[10.0.2.7/32]:26379`, its range from its first address), in name order,
each once. A reader refuses any other spelling, order, a repeat, an empty
entry or more than 16 entries, and with the line the manifest: a list it
cannot read never becomes "no list". The project file is normalised to
that spelling and refuses a name, an empty list and a range written from
an address past its prefix.

**Compatibility.** A node of 0.15 reads such a line as not a connection
line and refuses the whole manifest. A version with `allow-connection` is
gated by a new row of `upgrade::FORMATS`, `connection allow`, since
`0.16`, words `connect`: written only once the app's floor is at 0.16
and every live node of the app runs 0.16 or later. No capability word of
its own: every node of 0.16 reads the key and dials under it. The
refusal names the older node first, then the floor.

## Amendment of 2026-12-18: a SQL error carries the node's text

Built after 0.16.1 (#608, item 4). Section 9 passed a SQL error's message
and detail to the guest as the server sent them (MySQL's bounded to
4 KiB), and never logged them. A server holds the binding's credentials,
and one that is compromised can write them into an error's text, as a
NATS server could (#618, in 0.16.0); the text also names the database
user and the client's host (`'user'@'10.0.0.7'`).

**What the guest gets.** The error's codes and the node's own text:

- PostgreSQL: `sqlstate`, the node's `message`, `detail` always `none`,
  and `statement` in a batch.
- MySQL and MariaDB: `code` (the error number), `sqlstate`, the node's
  `message`, and `statement`.
- The SQLSTATE is the server's text too: it is passed only when it is
  five characters of `0-9` and `A-Z`, and is otherwise `XX000`
  (PostgreSQL) or `HY000` (MySQL). The error number is a number.
- The `message` is a name from fixed tables (the SQLSTATE's class, and
  for common codes the code's own name), then `the server's text is in
  the node's log`: `unique violation (integrity constraint violation);
  the server's text is in the node's log`. Code matches on `sqlstate`
  and `code`, never on the message.
- An error the node words itself (a `COMMIT` that rolled back an
  aborted transaction, `25P02`) keeps its text.

**What the operator's log gets.** One line at `info` per SQL error a
call or a transaction's call answers, with the app, the binding's label,
the SQLSTATE, the MySQL number and the server's message and detail,
escaped as guest output is (`guest_log::clean`) and cut at 4,096 bytes
once escaped. A guest chooses much of that text (`SELECT '...'::int`)
and one event can fail many calls, so these lines have a rate of their
own, as guest output has: 50 a second per app (bursts of 100) and 1,000
for the process, dropped past it and counted in a warning logged with
the next line that is. This reverses section 9's "never logged": the
line can quote row values (a duplicate key's value, a constraint's
row), which the operator, who holds the URL, can read in the database
anyway, and the database user and the client's host. The binding's
password, if the text quotes it verbatim, is replaced with `<password>`
first, where the call ran: the password of the pool it ran on, a retired
one included. It is replaced in the whole text the frame held, each
whole occurrence, and only then is the text cut to 4 KiB: one across
the cut is replaced whole (the marker may be cut). A start of it that
the cut leaves at the end is left as written: replacing it would tell a
guest that reads the log which guessed start was right, a byte at a
time. A password under 8 bytes is not replaced: a guest that can
read the log could otherwise test guesses (`SELECT 'guess'::int`) and
see the marker. Other credentials a server writes into its text (or the
password transformed) reach the log, which is the operator's, never the
guest's.
It is still in no metric, trace attribute or span (ADR 0044).

**By construction.** The wire parsers return a `ServerError`, which
holds the guest's record and the server's text apart; only the record
leaves it, and the node's own checks (MySQL's `--read-only` refusal is
told by its text) read the other half. A server's text can reach the
guest only by a change to that type.

**What it does not cover.** A server still chooses which valid SQLSTATE
and error number to answer, and the rows, column names and command tags
it returns are the guest's data. A Redis server's error (`server`) is
still passed as sent. (Since 2026-12-19 it is not; see the amendment of
that date.)

## Amendment of 2026-12-18: transactions' follow-ups

Built after 0.16.1 (#631).

- **A pool retired by a new URL or a deploy without the binding** still
  lets a transaction it lent run to its end, as the amendment of
  2026-12-15 says: at most `transaction-timeout-ms` (10 s) and the
  `ROLLBACK`'s second. That stays, and is now pinned by a test and said
  in the guide. Ending it at a rotation would turn every password
  rotation into failed transactions, and the old URL's credentials stay
  valid until the operator revokes them after the rotation (the guide's
  order). A tombstone, which ends the app, still ends them at once.
- **`wasmkeep_connect_rollback_seconds{binding}`**, a histogram: how long
  each rollback the node ran took, from its `ROLLBACK` (or the close of a
  connection it could not send one on) until the connection was given
  back or closed. Its tail shows a server slow to roll back, at
  `ROLLBACK_WAIT` (a second).
- **A transaction's calls are counted and traced as plain calls are.**
  `begin`, a statement and `commit` each count in
  `wasmkeep_connect_calls_total` when they end and, dropped before they
  answer (an event cut at its wall time), as `unknown_outcome`, which
  they were not before; each runs in a `connect` span with the binding,
  the kind and the outcome. A lent connection still shows as `in_use` in
  `wasmkeep_connect_pool_connections`; `wasmkeep_connect_lent_connections`
  is the count of those lent.

## Amendment of 2026-12-19: a Redis error keeps its first word

Built after 0.16.1 (#808), as the amendment of 2026-12-18 did for SQL.
A Redis or Valkey server's error reached the guest as sent, in
`command`'s `server` error, a `pipeline`'s or an `atomic`'s result, an
`error` node inside an array and the text of a block refused at `MULTI`
or while queueing. A compromised server could write the binding's
credentials there.

**What the guest gets.** The error's first word, up to its first space,
when it is 1 to 16 letters `A-Z` (`ERR`, `WRONGTYPE`, `NOSCRIPT`,
`BUSYGROUP`, a module's own), else `ERR`; then a space and the node's
text: a name from a fixed table for the common words, and `the server's
text is in the node's log`
(`WRONGTYPE wrong kind of value for the command; the server's text is in
the node's log`). Code that matched the first word still does; code that
read more of the text does not. A block refused while queueing keeps the
node's own prefix (`command 1 was refused while queueing: ERR ...`).

**What the operator's log gets.** One line at `info` per error handed
on, with the app, the binding's label and the word (read again from the
text once the password is replaced, so a password written as the word
is not logged beside its marker), the server's text
escaped, cut and with the password replaced exactly as a SQL error's
is, under the same rate (the two kinds share one budget per app and one
for the process). A guest chooses much of that text (a script's
`error_reply`, a key it names) and one pipeline can answer a hundred
errors, so the rate matters as much as for SQL. An error the node reads
and does not hand on (a block's `EXECABORT` after a refused command, the
answers of the handshake and the script probes) is not logged.

**Where it is cut.** Where the reader hands a guest's answer on: a
whole reply's error and an `error` node of a reply read under a guest's
budget, and the refusals of a block, which are read under a control
budget, cut when they become the block's answer. The node's text is
charged against the answer's byte cap as kept: where it is longer than
the server's, the difference is charged too, so a cluster pipeline,
which weighs its parts' replies as kept, and one server agree. The
texts waiting for the log are bounded by the same caps. The node's own checks
read the text first and are unchanged: a redirect (cut to its kind and
slot for the cluster router, or a fixed text), `READONLY` in sentinel
mode, the transient refusals of a block, `NOAUTH` and the script
probes. The texts wait on the connection and the pool logs them once
the call's answers are read, with the password of the pool the call ran
on. Unlike a SQL error, the cut is not by a type: `error` nodes are the
WIT's own strings, so a new path that hands on a server's error must
cut it too.

**What it does not cover.** The kept word is the server's choice: it
can carry 16 letters (the longest standard words are about 12:
`NOMASTERLINK`), and a password made only of 16 or fewer capital letters
could be written as the word. The node does not compare the word with
the password: a guest can make the server answer an error whose word it
chooses (a script's `error_reply`), so a comparison would let it test
guesses. Status replies, bulk strings and every other reply node are the
guest's data, as rows are for SQL.

## Amendment of 2026-12-29: a connect in progress is waited for

The rule of 2026-12-15 (#662) did not wait for a connect in progress. The
pool full, each call for an endpoint with none in use then closed another
endpoint's idle connection and opened its own, for as long as the first
connect took. Where opening takes longer than a call (TLS and a login some
way from the server), a burst to one endpoint took the whole pool, the calls
to the others took it back the same way, and this could go on for as long as
the calls did: about 65 connections a second for twelve callers, a pool of 4
and three endpoints, and a quarter of the calls per second.

- **A connection being opened counts as one in use** at the endpoint its
  connect goes to first, from the checkout that gave its slot until the
  connect ends. A call for that endpoint waits for it by the same rules: it
  closes another endpoint's connection only when that one has served nothing
  for 250 ms, or, once the call has waited 500 ms (half its wait if shorter),
  when that one's endpoint keeps another.
- **An endpoint that never answers a connect** holds its calls until their
  wait for a connection ends, with `pool busy`. Before, each opened its own
  connect and ended the same way, `unavailable`, with nothing sent, and took
  the connections of the endpoints that do answer.
- **The two times are unchanged.** With calls so slow that a queue waits
  500 ms, a connection still moves between endpoints, a few a second at most.
