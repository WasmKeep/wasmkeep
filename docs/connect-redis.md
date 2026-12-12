# Redis and Valkey through a connection

An app reaches an external Redis or Valkey server through a
**connection**: a binding the app declares by name, whose URL (host,
password, database index) is a secret only the node reads. Actors and the
front call `command`, `pipeline` and `atomic` on the binding; the node
keeps a pool of connections and checks where they may go. The design is
[ADR 0032](adr/0032-external-databases-and-brokers.md), and most of what
[PostgreSQL through a connection](connect-postgres.md) says holds here
too: this page says what differs.

Examples: [`examples/redis`](../examples/redis) (Rust) and
[`examples/ts-redis`](../examples/ts-redis) (TypeScript), the same app
with the same answers.

## Declare the binding, set its URL

```toml
[connections.cache]
kind = "redis"
classes = ["sessions", "_front"]  # who may call it; "_front" is the front
pool = 5                          # connections per node (default 5)
max-rows = 10000                  # optional: nodes in an answer, at most the default
max-bytes = 8388608               # optional: bytes in an answer, at most the default (8 MiB)
```

The URL is a secret of the binding's name, as for PostgreSQL
(`wasmkeep secrets set ... --connection cache < url`, `--connection
cache=FILE` on a node, `cache=redis://...` in the `[dev] connections`
file). Its grammar is closed:

- `redis://` (plain TCP) or `rediss://` (TLS);
- an optional `user:password@` or `:password@` (a user needs a password;
  without either, no `AUTH` is sent);
- one host, a name or an IP literal (IPv6 in brackets), and an optional
  port (6379); from 0.15, up to eight hosts separated by commas, each
  with its own port (`:pw@r1,r2:6380` before the index), accepted under the same
  floor as for [PostgreSQL](connect-postgres.md#declare-the-binding-set-its-url);
- an optional database index, `/0` to `/9999` (0 when absent).

Anything else (a query such as `?db=1`, a fragment, an empty or repeated
host, a Unix socket) is refused when the secret is set, naming the binding and the
reason, never a part of the URL. A binding of kind `redis` whose URL is a
`postgres://` one, or the other way round, fails its calls with
`not-allowed`.

A component that calls the connector imports `wasmkeep:connect/redis`.
A version with a `redis` binding, and such a component, are accepted only
once every node of the app runs 0.14 or later (it announces
`connect-redis`) and the app's upgrade floor is at 0.14 (`wasmkeep
cluster upgrade finalize`); before that they are refused, naming what
blocks. A node of 0.13 would read the `redis` binding as a kind it does
not carry and refuse the whole version.

## Call it

Rust ([`wasmkeep_sdk::redis`](../crates/wasmkeep-sdk/README.md#redis-and-valkey)):

```rust
use wasmkeep_sdk::redis;

let set = redis::command("cache", &["SET", "session:42", "token", "NX", "EX", "3600"])?;
let token = redis::command("cache", &["GET", "session:42"])?;
let replies = redis::pipeline("cache", &[&["INCR", "a"][..], &["GET", "b"]])?;
let block = redis::atomic("cache", &[&["INCR", "visits"][..], &["EXPIRE", "visits", "60"]])?;
```

TypeScript ([`@wasmkeep/sdk/redis`](../sdks/typescript/README.md#redis-and-valkey)):

```ts
import * as redis from "@wasmkeep/sdk/redis";

const set = redis.command("cache", ["SET", "session:42", "token", "NX", "EX", 3600]);
const token = redis.asString(redis.command("cache", ["GET", "session:42"]));
const replies = redis.pipeline("cache", [["INCR", "a"], ["GET", "b"]]);
const block = redis.atomic("cache", [["INCR", "visits"], ["EXPIRE", "visits", 60]]);
```

- **`command`**: one command; its reply, or `Error::Server` with the
  server's error (`WRONGTYPE ...`; in TypeScript a `RedisError` of kind
  `server`).
- **`pipeline`**: several commands in one round trip, in order, not
  atomic: another client's command can run between two of them. One
  result each, its reply or the server's error.
- **`atomic`**: several commands as `MULTI` ... `EXEC` on one
  connection, run together with no other client's command between them.
  One result each. As in Redis, a command that fails at run time does not
  undo the others. When the server refuses `MULTI`, or a command while
  queueing (a wrong number of arguments, no permission, out of memory),
  none of them runs and the call fails (`not-allowed`, or `unavailable`
  for a server loading or busy).

A reply comes back as a tree (`Value`: nil, status, integer, bulk,
array, and an error inside an array, as a script's table can hold; in
TypeScript `{ tag, val }` objects, and a `pipeline` or `atomic` result is
`{ ok: true, value }` or `{ ok: false, error }`). The host sends it as a
flat list of nodes (the WIT's `reply`), which the SDK rebuilds. The
default timeout is 2 s (`command_with` and the others take
`Options::timeout_ms`; in TypeScript the last argument, `{ timeoutMs }`),
never past the event's deadline. The node speaks RESP2.

At most 100 commands in a `pipeline` or an `atomic`, and 4 MiB of
arguments. An answer is capped by the binding's `max-rows` (counted in
nodes: each value, array and array element is one) and `max-bytes`.

### Refused before anything is sent

A command that would block a pooled connection, change it for the next
caller, or administer the server is refused with `not-allowed`, in any
case, alone or in a pipeline or a block (which then sends nothing):

- blocking: `BLPOP`, `BRPOP`, `BLMOVE`, `BLMPOP`, `BRPOPLPUSH`,
  `BZPOPMIN`, `BZPOPMAX`, `BZMPOP`, `XREAD` and `XREADGROUP` with
  `BLOCK`, `WAIT`, `WAITAOF`;
- the subscribe family, `MONITOR`, and the replication commands (`SYNC`,
  `PSYNC`, `REPLCONF`), which turn the connection into a stream;
- the connection's own state: `MULTI`, `EXEC`, `DISCARD`, `WATCH`,
  `UNWATCH` (use `atomic`), `SELECT` (the database is the URL's), `AUTH`,
  `HELLO`, `CLIENT`, `RESET`, `QUIT`, `READONLY`, `READWRITE`, `ASKING`;
- administration: `CONFIG`, `DEBUG`, `SHUTDOWN`, `REPLICAOF`, `SLAVEOF`,
  `FAILOVER`, `FLUSHALL`, `FLUSHDB`, `SAVE`, `BGSAVE`, `BGREWRITEAOF`,
  `ACL`, `MODULE`, `CLUSTER`, `SCRIPT KILL`, `FUNCTION KILL`, and
  `SCRIPT DEBUG`, which turns the connection's next script into a
  debugging session;
- an empty command.

Scripts (`EVAL`, `EVALSHA`, `FCALL`) are allowed: they are how Redis does
a conditional write in one step. A script runs to its end or to the
call's timeout, after which the node closes the connection; Redis keeps
running the script anyway, and other clients wait for it. Cluster
redirections (`MOVED`, `ASK`) are not followed: they come back as server
errors. Since nothing a caller may send changes the session, a
connection goes back to the pool as it is once every reply was read.

## The failure model

Everything [the PostgreSQL page](connect-postgres.md#the-failure-model)
says about durability, at-least-once events and the absence of fencing
holds: **every external write must be safe to run twice.**

| Error | What it means | Run it again? |
| --- | --- | --- |
| `server` (`command` only) | The server answered an error; the command did not run | After fixing the cause |
| `not-allowed` | No such binding, another kind, the class is not listed, no URL, a refused command, or a block the server refused; nothing ran | No |
| `unavailable` | Nothing of the call ran: `pool busy`, `node busy`, `not held`, the connect failed, or the server refused a block for now (loading, busy) | Yes, it cannot run twice |
| `timeout` | The deadline passed after the call was sent: what it changes may have happened, and may still | Only if keyed |
| `unknown-outcome` | The connection broke once a byte may have left: what it changes may have happened | Only if keyed |
| `too-large` | The request or the answer passed a limit. A request over a limit is not sent; an answer is read after its commands ran, so they ran, `atomic` included, and only the replies are lost | Only if keyed |

A `pipeline` or an `atomic` that answers carries one result per command:
an error there is that command's, and the others ran.

### How to key a write

`SET key value NX` writes once. A write that must change more than one
thing only when it is new goes in one script, so the check and the writes
happen in one step on the server:

```lua
if redis.call('SET', KEYS[1], '1', 'NX', 'EX', ARGV[1]) then
  return redis.call('INCR', KEYS[2])
end
return tonumber(redis.call('GET', KEYS[2]) or '0')
```

A `pipeline` or `atomic` of `SET ... NX` then `INCR` would not do: the
`INCR` runs whether or not the `SET` did. `examples/redis` (and
`examples/ts-redis`) keys each visit by the client's `Idempotency-Key`
this way, retries once inside the event after an unknown outcome, and
answers a `503` with `Retry-After` when the outcome stays unknown. Keep
the keys (their `EX`) at least as long as a client may resend.

### What a kill inside a block leaves

The whole block, or nothing of it. The node sends `MULTI` alone and reads
its `+OK`, then the commands and `EXEC` in one write. A connection lost
before `EXEC` reaches the server (the node killed, its event stopped, the
network cut) makes the server discard the queued commands; once `EXEC`
has reached it, the server runs the whole block whatever happens to the
connection. The caller that never saw the answer gets `unknown-outcome`
or `timeout` (or the event never finished), and a keyed rerun lands once.
A server that restarts loses what it had not persisted, as Redis always
does: that is the server's durability, set by its own configuration.

## Where a connection may go

As for PostgreSQL: public addresses, and the private ones
`--allow-connection RANGE[:PORT]` opens, checked on the address actually
connected to. Plain TCP (`redis://`) is accepted only to an address
inside an `--allow-connection` range: `AUTH` sends the password as it is,
so a plain connection belongs on a private network the operator opened.
`rediss://` verifies the server's certificate against the URL's host
name, the built-in roots and `--outbound-ca`. Redis's port is not on the
blocked list.

The password and the URL are in no log line, metric, trace or error. A
connect that fails reaches the guest as `unavailable("the connection
could not be opened")` whatever the cause; the cause (refused by policy,
TLS, `auth`) goes to the operator's log and to
`wasmkeep_connect_connects_total`. The server's answer to `AUTH` and
`SELECT` is never logged or returned. A server error's text goes to the
guest as the server sent it, since it can quote keys or values, and is
never logged by the node.

## Pools

As for PostgreSQL ([pool sizing](connect-postgres.md#pool-sizing)): one
pool per node, app and binding, at most `pool` connections, closed after
60 s idle; a call waits at most 1 s for a connection. Redis has no
cancel: a connection the node closes while its commands may still run (a
timeout, a stopped event, a pipeline or a block whose answers passed a
cap) keeps its slot `closing` for 2 s, so a node does not open a
connection for every command it gives up on. One the server closed, or
whose single command's answer passed a cap, frees its slot at once. The
server's own `maxclients` is the hard ceiling; size it above 2 × nodes ×
`pool` per binding.

## Watching it

The metrics are PostgreSQL's, with `kind="redis"` on
`wasmkeep_connect_calls_total` and `wasmkeep_connect_call_seconds`; a
trace's `connect` span carries the binding, the kind and the outcome,
never a command or a reply.
