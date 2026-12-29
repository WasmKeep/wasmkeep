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

For how `pool` adds up across nodes and what a call does when none is free, see [Connections: many actors, one database](connections.md).

The URL is a secret of the binding's name, as for PostgreSQL
(`wasmkeep secrets set ... --connection cache < url`, `--connection
cache=FILE` on a node, `cache=redis://...` in the `[dev] connections`
file). Its grammar is closed:

- `redis://` (plain TCP) or `rediss://` (TLS);
- an optional `user:password@` or `:password@` (a user needs a password;
  without either, no `AUTH` is sent);
- one host, a name or an IP literal (IPv6 in brackets), and an optional
  port (6379); or up to eight hosts separated by commas, each
  with its own port (`:pw@r1,r2:6380` before the index)
  (in [cluster mode](#a-redis-or-valkey-cluster) the hosts are seeds, in
  [sentinel mode](#redis-or-valkey-sentinel) the sentinels; otherwise a
  connection goes to the first that opens);
- an optional database index, `/0` to `/9999` (0 when absent).

Anything else (a query such as `?db=1`, a fragment, an empty or repeated
host, a Unix socket) is refused when the secret is set, naming the binding and the
reason, never a part of the URL. A binding of kind `redis` whose URL is a
`postgres://` one, or the other way round, fails its calls with
`not-allowed`.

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

Python (`wasmkeep.redis`), Go (the package `sdks/go/redis`), C and Zig (with the
C SDK's `wasmkeep_connect.c` in the build):

```python
from wasmkeep import redis

redis.command("cache", ["SET", "session:42", "token", "NX", "EX", 3600])
token = redis.text(redis.command("cache", ["GET", "session:42"]))
visits, _ = redis.atomic("cache", [["INCR", "visits"], ["EXPIRE", "visits", 60]])
```

```go
_, err := redis.Command("cache", "SET", "session:42", "token", "NX", "EX", 3600)
reply, err := redis.Command("cache", "GET", "session:42")
token, ok := redis.Text(reply)
replies, err := redis.Atomic("cache", redis.Cmd("INCR", "visits"), redis.Cmd("EXPIRE", "visits", 60))
```

```c
wk_redis_reply reply;
if (!wk_redis_command(&reply, "cache", wk_str("GET"), wk_str("session:42"))) return wk_reply(503, "%s\n", wk_error());
if (reply.value.type == WK_REDIS_BULK) { /* reply.value.as.text */ }
wk_redis_reply_free(&reply);
```

```zig
var reply = try wk.redis.command("cache", &.{ "GET", "session:42" }, .{});
defer reply.deinit();
const token = reply.value().text(); // null if there is no such key
```

One contract test asks every SDK the same questions of a real server, and holds
each answer against Rust's.

- **`command`**: one command; its reply, or `Error::Server` with the
  server's error (`WRONGTYPE ...`, see [server errors](#server-errors);
  in TypeScript a `RedisError` of kind `server`).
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
`{ ok: true, value }` or `{ ok: false, error }`; in Python and Go the
language's own values, with a `ReplyError` where the server answered one, and in
C and Zig a tree of values). The host sends it as a
flat list of nodes (the WIT's `reply`), which the SDK rebuilds. The
default timeout is 2 s (`command_with` and the others take
`Options::timeout_ms`; in TypeScript the last argument, `{ timeoutMs }`),
never past the event's deadline. The node speaks RESP2.

### Server errors

No text a Redis server writes into an error reaches the guest,
wherever the error is: `command`'s `server` error, a `pipeline`'s
or an `atomic`'s result, an error inside an array, and a block refused
at `MULTI` or while queueing. A server holds the binding's credentials,
and one that is compromised could write them there, as a SQL server
could ([PostgreSQL's errors](connect-postgres.md#what-an-error-tells-you)).
The guest gets the error's first word, the part code matches on, then a
text of the node's own:
`WRONGTYPE wrong kind of value for the command; the server's text is in
the node's log`, or `NOSCRIPT no script with that digest; ...`. The word
is kept when it is 1 to 16 letters `A-Z` up to the first space (`ERR`,
`WRONGTYPE`, `NOSCRIPT`, `BUSYGROUP`, a module's own); anything else
becomes `ERR`. Match on the first word (`starts_with("WRONGTYPE ")`, or
the text up to its first space), never on the rest. A script's own
`redis.error_reply("MYAPP_LIMIT ...")` is cut the same way (`_` is not a
letter, so it reads `ERR`): name a script's errors with letters only,
or return a value instead of an error. The kept word is still the
server's: an all-capital password of 16 letters or fewer, reflected as
the first word, would come back to the guest, so do not give a binding a
password that is one all-capital word.

The server's text goes to the node's log at `info`, one line per error
handed on, with the app, the binding and the word, escaped as guest
output is and cut at 4,096 bytes once escaped, the binding's password
(8 bytes or more) replaced with `<password>`, each whole occurrence,
before the text is cut: the password of the pool the call ran on. A guest chooses
much of that text (a script's error, a key it named) and one pipeline
can answer a hundred errors, so these lines share the SQL connectors'
rate: 50 a second per app (bursts of 100) and 1,000 for the process;
past it they are dropped, and the next line logged is a warning with
how many were. The node's own reading of an error is unchanged: a
redirect (`MOVED`, `ASK`), `READONLY` in sentinel mode, a block refused
for now (`LOADING`, `BUSY`, `TRYAGAIN`) and the script probes read the
server's text before it is cut.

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
  `FAILOVER`, `FLUSHALL`, `FLUSHDB`, `SWAPDB`, `SAVE`, `BGSAVE`, `BGREWRITEAOF`,
  `ACL`, `MODULE`, `CLUSTER`, `SCRIPT KILL`, `FUNCTION KILL`, and
  `SCRIPT DEBUG`, which turns the connection's next script into a
  debugging session;
- the commands that make the server connect to an address the caller
  names, which the node's `--allow-connection` policy never checked:
  `MIGRATE` (it sends a key's value to any host and port), `SENTINEL`
  (`SENTINEL MONITOR` on a sentinel), and `REPLICAOF`, `SLAVEOF`,
  `FAILOVER` and `CLUSTER` above, on every binding whatever its mode
  (inside a script, the user's ACL decides: see
  [scripts need a narrowed Redis user](#scripts-need-a-narrowed-redis-user));
- `PUBLISH` and `SPUBLISH` to a channel starting with `__sentinel__:`,
  where sentinels announce themselves and their primary, on every binding
  whatever its mode;
- an empty command, and one whose name is not a command's: a name is 1 to
  64 characters of `A-Z`, `a-z`, `0-9`, `_`, `.`, `|` and `-` (`GET`,
  `JSON.GET`, `FT._LIST`). So is a sub-command of `SCRIPT` or `FUNCTION`,
  and an option of `XREAD` or `XREADGROUP`, which must also be one the
  node knows (`COUNT`, `BLOCK`, `GROUP`, `NOACK`, `CLAIM`, `STREAMS`).
  Every other argument is data and may hold any bytes.

The refusal list matches command names the node sees. It does not apply
inside a script, to module commands, or to commands the server renamed;
the Redis user's ACL is the control for those. A script can publish: on a
server sentinels watch, give the binding's user the channels the app uses
and no other (`resetchannels &app:*`, rather than `&*`).

Everything else is sent as you wrote it: strings, hashes, lists, sets,
sorted sets, streams without `BLOCK`, `PUBLISH`, `SCAN`, module commands (cluster mode
[takes fewer](#a-redis-or-valkey-cluster)). For what is refused:

| You want to | Use |
| --- | --- |
| Take work from a list (`BLPOP`) | `LPOP` or `LMOVE` from an [alarm](concepts.md#alarms) set again while there is work, or a WasmKeep [queue](kv-and-queues.md#queues), which needs no Redis |
| Wait for stream entries (`XREAD BLOCK`) | `XREAD` or `XREADGROUP` with `COUNT` and no `BLOCK`, from an alarm |
| Run several commands together (`MULTI`) | `atomic` |
| Write only if a value did not change (`WATCH`) | A script, with a [narrowed user](#scripts-need-a-narrowed-redis-user); or let one actor own the value: it handles one event at a time |
| Use another database (`SELECT`) | A second binding, its URL with that index |
| Empty a database (`FLUSHDB`) | `SCAN` and `UNLINK` on the app's own keys (not in cluster mode, which refuses `SCAN`), or your own Redis tools |
| Change settings, users or replication | Your own Redis tools, with an administrator's user |

**Nothing replaces `SUBSCRIBE` yet:** a message published in Redis does
not wake an actor. Have the publisher add to a stream (`XADD`), which
keeps what nobody has read, and read it from an alarm; or have it call
the actor over HTTP.

### Give each app its own Redis user

The node's refusals are a second lock. The first is the server's: a user of the
app's own, with its keys, its channels and the commands it needs (see
[scripts](#scripts-need-a-narrowed-redis-user) for an `ACL SETUSER` line).
It holds inside scripts and for module commands, where the refusals do not.

How much it matters depends on whose server it is:

- **Your code, your server.** The refusals mostly catch mistakes.
- **Several apps or customers on one server.** Give each its own user. An
  app that reaches past its keys reaches the others' data.
- **Other people's code, your server.** Do not rely on the refusals alone, and
  prefer a server for each customer.

**The database index is not a boundary.** The URL's index chooses where
commands without one of their own go. `MOVE`, `COPY ... DB` and a script's
`SELECT` reach the server's other databases, and channels are shared by
all of them. What must be kept apart needs a server of its own, or a user
whose ACL allows only its own keys and channels (`~app:* &app:*`).

### Scripts need a narrowed Redis user

Scripts and functions (`EVAL`, `EVAL_RO`, `EVALSHA`, `EVALSHA_RO`,
`FCALL`, `FCALL_RO`) are how Redis does a conditional write in one step,
but a script can call `MIGRATE` or `CLUSTER MEET` itself, which make the
server connect to an address the script names, beyond the node's
connection policy. So when the node opens a connection, after `AUTH`, it
asks the server whether the binding's user may run them: it sends
`MIGRATE 192.0.2.1 1 "" 0 1 KEYS <random key>` (with no such key the
server answers `NOKEY` and dials nothing) and `CLUSTER MEET not-an-ip 0`
(refused before any change). Only the user's ACL refusing the command, a
command the server does not know (renamed away), or, for `CLUSTER MEET`,
a server without cluster support, count as closed; any other answer
counts as open. While either is open, every script and function answers
`not-allowed`, naming the binding and the fix, and nothing of the call
is sent; every other command is served. `SCRIPT LOAD` and `FUNCTION LOAD`
are not refused. In cluster mode each primary's connections are probed;
in sentinel mode the primary's. A cluster pipeline that spans several
primaries and holds a script is checked whole before any part is sent:
each primary a script goes to must be known closed (one with no
connection yet gets one first, with an `EXISTS` of the script's first
key), and a script without a key needs every primary closed; otherwise
the whole pipeline answers `not-allowed` and nothing of it is sent.

To run scripts, give the binding a user without the two commands:

```text
ACL SETUSER app on >PASSWORD ~* &* +@all -migrate -cluster|meet
```

or, on an existing user, `ACL SETUSER app -migrate -cluster|meet`. On a
server sentinels watch, name the app's channels in place of `&*`, as
[above](#refused-before-anything-is-sent). Do not
use `-@dangerous` for this: it also takes `ROLE`, which a sentinel
binding asks the primary at each open, and other commands an app may use.
On the `default` user (a URL without a user name), scripts answer
`not-allowed` until that user is narrowed the same way.

A script runs to its end or to the
call's timeout, after which the node closes the connection; Redis keeps
running the script anyway, and other clients wait for it. Since nothing
a caller may send changes the session, a connection goes back to the
pool as it is once every reply was read.

A binding without `mode = "cluster"` does not follow a cluster's
redirections: a `MOVED` or `ASK` answer comes back as a server error with
a fixed text that says to set the mode, never the address it named.

## A Redis or Valkey cluster

`mode = "cluster"` on the binding reaches a Redis Cluster or a
Valkey cluster:

```toml
[connections.cache]
kind = "redis"
classes = ["sessions"]
mode = "cluster"
```

The URL's hosts
are seeds: the node asks the first that answers for the
cluster's shards (`CLUSTER SHARDS`, or `CLUSTER SLOTS` before Redis 7)
and keeps the map of its 16,384 slots, asked again by each new
connection. A malformed endpoint or TLS port invalidates the shard
answer. A null endpoint can still use the node's advertised IP.
The database is 0 (a cluster has no other). A URL naming
another is refused at the call. Then:

- **Each command goes to the primary of its key's slot.** The node knows
  where each command it routes holds its keys (the data commands of
  strings, keys, hashes, lists, sets, sorted sets, streams, bitmaps,
  HyperLogLog and geo, and `EVAL`, `EVALSHA`, `FCALL` by their declared
  keys); any other command is refused with `not-allowed` before anything
  is sent, never guessed. `PING`, `ECHO`, `TIME` and `PUBLISH` go to any
  primary. `KEYS`, `SCAN`, `DBSIZE`, `RANDOMKEY`, `SCRIPT LOAD` and
  `FUNCTION` are refused: on a cluster they see or change one node only.
  A script cached by `EVALSHA` is cached per node; send `EVAL`.
- **Redirects are followed.** `MOVED` (the slot has a new owner) moves the
  slot in the map and the command is sent there; `ASK` (the slot is
  migrating) sends it once to the node it names, after `ASKING`. A
  redirect means the command did not run, so this never runs one twice.
  A call follows at most five rounds of redirects, then answers
  `unavailable` (nothing ran). A script or a function (`EVAL`, `EVALSHA`,
  `FCALL`) is the exception: a script's own error reply can read as a
  redirect after it wrote, so it is not sent again; it answers a
  `TRYAGAIN` error saying it may have run, and the next call goes to the
  slot's new node.
- **A pipeline is split by node,** each part sent in order, one part
  after another, and the replies come back in the order of the commands.
  Commands on one slot keep their order. Different slots have no order
  between them. If a later command on the same slot may have run, the
  node skips the earlier command's redirect. That command gets its own
  `TRYAGAIN` saying it did not run, just as when its slot keeps moving.
  A stalled map refresh closes the connection and preserves the replies
  already read. Once any part ran, a part that cannot be sent makes
  the call `unknown-outcome`, never
  `unavailable`. The answer's caps hold for the whole pipeline.
- **An atomic block runs on one node,** so all its keys must hash to one
  slot: give them a hash tag (`{user42}:visits`, `{user42}:seen`; only
  the part in braces is hashed). A block whose keys hash to several slots
  is refused with `not-allowed` before anything is sent. A block
  redirected while queueing ran nowhere (`EXEC` aborts it) and is sent
  whole to the slot's new node. A primary lost inside a block answers
  `unavailable` (before it was sent), `unknown-outcome` or the block's
  result, never a part
  ([what a kill inside a block leaves](#what-a-kill-inside-a-block-leaves)).
- **The pool** is one per binding, as for one server: its `pool` bound
  counts the connections to every primary together. An idle connection
  to a node that is no longer a primary of the map is closed. When the
  pool is full and a call needs a primary none of its idle connections
  reaches, it waits for a connection of its own primary that is in use or
  being opened, rather than close another primary's idle one. Another primary's idle
  connection is closed to open one for it only when its primary has
  none, when that idle connection has served nothing for 250 ms, or,
  once the call has waited 500 ms (half its wait if shorter), when that
  primary keeps another connection. So steady calls over every primary
  keep their connections, and a shift of the calls from one primary to
  another moves connections over in a fraction of a second. A pool
  smaller than the calls in flight still moves a spare connection
  between primaries now and then (a few a second at most). Size `pool` at least to the number of
  primaries plus the calls a node runs at once on the binding: a call to
  a primary whose only connection is held by a slow call waits for it,
  and answers `pool busy` after 1 s if no other primary has a connection
  to spare. A call to a primary whose connects fail closes nothing for
  room while the node waits before its next attempt.

Every node the cluster names (in its shards' answer or in a redirect) is
checked against the [connection policy](#where-a-connection-may-go)
before the node sends it anything: its name resolved, and at least one of
its addresses inside an `--allow-connection` range (or public, over
TLS). A node outside it answers `not-allowed` and is never dialled; the
connect then checks the address it dials again, as for every connection.
Open the cluster's whole subnet, or each node, with `--allow-connection`.
A binding's own
[`allow-connection`](connections.md#where-a-bindings-credentials-may-go-allow-connection)
narrows that check for its nodes too. A redirect to a node the cluster's own answer did not list is not
followed. Over `rediss://` the nodes' TLS ports are used and each
certificate is verified against the name the cluster gives for that
node: have the nodes announce names their certificates carry
(`cluster-announce-hostname` and `cluster-preferred-endpoint-type
hostname`), or IP addresses in their certificates.

A cluster's replication is asynchronous too, so a failover can lose
writes a primary acknowledged before its replica took them, and writes a
primary cut off from most of the cluster took before its
`cluster-node-timeout` passed and it stopped taking them, whatever the
client does. The node sends a slot's commands to the primary its map
names until that primary redirects or refuses them or its connection
breaks; it adds no bound of its own, so the cluster's
`cluster-node-timeout` is the bound. What an actor sees: a write
acknowledged and then lost answered success, and nothing tells it later.
A call cut by the primary's death answers `unknown-outcome` once a byte
may have left, or `unavailable` if nothing was sent; an atomic block
cut by a kill answers `unknown-outcome`, and ran whole or not at all
([what a kill inside a block leaves](#what-a-kill-inside-a-block-leaves)).
A keyed rerun then goes to the slot's new primary. Keep writes keyed
([the failure model](#the-failure-model)), and set
`min-replicas-to-write` on the primaries if losing them matters.

No node's address reaches the guest, a log line or a metric. A replica is
never read from: every call goes to a primary.

## Redis or Valkey Sentinel

`mode = "sentinel"` on the binding reaches a primary that
Redis Sentinel or Valkey Sentinel watches and fails over:

```toml
[connections.cache]
kind = "redis"
classes = ["sessions"]
mode = "sentinel"
master = "mymaster"   # the name the sentinels monitor the primary under
```

`master` is required with this mode and refused without it: 1 to 64
letters, digits, `.`, `_` or `-`. The two modes exclude each other (one
`mode` key). The URL's hosts are the sentinels, up to eight, each
with its port (write it: a host without one is 6379, and sentinels
usually listen on 26379):

```text
redis://:password@sentinel-1:26379,sentinel-2:26379,sentinel-3:26379/0
```

- **The primary is asked of the sentinels.** Before a call, unless the
  binding already knows its primary, the node asks the sentinels in the
  URL's order (`SENTINEL get-master-addr-by-name`), over a connection of
  its own to each, until one names a primary. One call asks at a time;
  the others wait for its answer. The sentinels get that question and
  nothing else: no command of a guest goes to them.
- **Every address a sentinel names is checked** against the
  [connection policy](#where-a-connection-may-go) before the node sends
  it anything: its name resolved, and at least one of its addresses
  inside an `--allow-connection` range (or public, over TLS). An address
  outside it is never dialled: the next sentinel is asked, and when none
  named an allowed primary the call answers `not-allowed`. Open the
  subnet of the primary and its replicas, since a failover moves the
  primary to a replica's address.
- **The primary is confirmed.** A new connection asks its server `ROLE`
  after `AUTH` and `SELECT`, and is kept only on a primary; a pooled
  connection asks again before a call once its last answer is a second
  old. After `ROLE` the node checks the address again. If Sentinel named
  another primary during the wait, even a `master` reply from the old one
  cannot authorize the call. The node closes the connection and returns
  `unavailable` without sending the command, as it does if the role changed
  or the call ran out of time while waiting for confirmation. An atomic
  block checks the address again after `MULTI`, before sending the
  commands and `EXEC`. The URL's user needs `ROLE` (it is in `@admin`,
  which the default user has).
- **After a failover.** A write sent to a server that became a replica
  returns `READONLY`. A plain command did not run. A script or function
  can return the same error after writing, so its outcome is unknown.
  The host does not resend either kind of command.
  That connection is closed. An `atomic` block queued there answers
  `unavailable`: none of it ran. The sentinels are asked again after a
  call that met trouble (a connect that failed, a connection that broke,
  a timeout) and every two seconds while calls come, in the background,
  so the binding moves to the new primary without a restart, and every
  idle connection to the old one is closed. A call cut by the failover
  after a byte left answers `unknown-outcome`, before that
  `unavailable`, as for every connection.
- **Credentials and TLS.** One URL's credentials serve the sentinels and
  the primary: give the sentinels the same password or ACL user
  (`requirepass`, or `user` in their configuration). A sentinel with no
  password at all, which answers `AUTH` that none is configured, is
  asked without one. Over `rediss://` the sentinels and the primary are
  reached over TLS; each certificate is verified against the name it is
  reached by: a sentinel's from the URL, the primary's from the
  sentinel's answer (an IP address, unless the sentinels announce names:
  `sentinel announce-hostnames yes` with `resolve-hostnames yes`), so put
  that name or address in the primary's certificate. A connection to a
  sentinel takes one of the node's connector sockets while it asks, and
  is closed after the answer.
- Commands otherwise behave as without a mode: one server's `command`,
  `pipeline` and `atomic`, the same refusals, caps and timeouts, the
  URL's database index.

Sentinel's replication is asynchronous, so a failover can lose writes
the old primary acknowledged before its replica took them, and writes it
took after the replica stopped following it. The two-second refresh
interval does not bound how quickly Sentinel detects a change or how
long its reply takes. Work already sent can still run. Keep
writes keyed ([the failure model](#the-failure-model)), and set
`min-replicas-to-write` on the servers if losing them matters.

No address a sentinel names reaches the guest, a log line or a metric,
and the password is in none of them. The sentinels are trusted to name
the primary: the node sends the URL's credentials to the server they
name once the connection policy admits it (and, over TLS, once its
certificate matches), so keep the sentinels as trusted as the servers,
and the `--allow-connection` ranges as narrow as the servers' subnet.
A binding can be narrower than the node: with
[`allow-connection`](connections.md#where-a-bindings-credentials-may-go-allow-connection)
listing its sentinels and servers, a primary a sentinel names outside
the list is never dialled, and the call answers `not-allowed` naming the
binding and the key.

## The failure model

Everything [the PostgreSQL page](connect-postgres.md#the-failure-model)
says about durability, at-least-once events and the absence of fencing
holds: **every external write must be safe to run twice.**

| Error | What it means | Run it again? |
| --- | --- | --- |
| `server` (plain `command`) | The command did not run | After fixing the cause |
| `server` (`EVAL`, `EVALSHA`, `EVAL_RO`, `EVALSHA_RO`, `FCALL`, `FCALL_RO`) | Unknown outcome. A script or function can write before returning an error | Only if keyed |
| `not-allowed` | No such binding, another kind, the class is not listed, no URL, a refused command, a block the server refused, or a server outside the policy that a cluster or a sentinel named; nothing ran | No |
| `unavailable` | Nothing of the call ran: `pool busy`, `breaker open`, `node busy`, `not held`, the connect failed, or the server refused a block for now (loading, busy, a cluster's slot migrating or down), or a cluster's slot kept moving | Yes, it cannot run twice |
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

The password and the URL are in no log line, metric, trace or error;
the one place a server can put the password is its own error text,
which goes to the node's log with the password replaced
([server errors](#server-errors)). A
connect that fails reaches the guest as `unavailable("the connection
could not be opened")` whatever the cause; the cause (refused by policy,
TLS, `auth`) goes to the operator's log and to
`wasmkeep_connect_connects_total`. The server's answer to `AUTH` and
`SELECT` is never logged or returned. A server error reaches the guest
as its first word and the node's text; a redirect (`MOVED`, `ASK`),
which names another node, as a fixed text that names none.

## Pools

As for PostgreSQL ([pool sizing](connect-postgres.md#pool-sizing)): one
pool per node, app and binding, at most `pool` connections, closed after
60 s idle; a call waits at most 1 s for a connection. Redis has no
cancel: a connection the node closes while its commands may still run (a
timeout, a stopped event, a pipeline or a block whose answers passed a
cap) keeps its slot `closing` for 2 s, so a node does not open a
connection for every command it gives up on. One the server closed, or
whose single command's answer passed a cap, frees its slot at once. The
server's own `maxclients` is the hard ceiling; size it above nodes ×
`pool` per binding, or, with
[`pool-total`](connections.md#a-limit-for-the-whole-cluster-pool-total),
above the total plus one node's ceiling. In cluster mode a total covers
the connections to every primary together, so one primary sees at most
the total.

## When the server is down

The binding's circuit breaker works as
[PostgreSQL's](connect-postgres.md#when-the-server-is-down): after 5
failures in a row to reach the server (a failed connect, or a call sent
that heard nothing back for a second before it timed out) it answers
`unavailable("breaker open")` at once for 1 s, then lets one call through;
the pause doubles up to 5 s while that call fails, and any answer closes
it. A cluster binding has one breaker for all its shards; a sentinel
binding counts its primary's connects and calls, not the sentinels'
answers. Errors the server answers, refusals by the node and
`unknown-outcome` never count.

## Watching it

The metrics are PostgreSQL's, with `kind="redis"` on
`wasmkeep_connect_calls_total`, `wasmkeep_connect_call_seconds` and
`wasmkeep_connect_errors_total` (`error="server"` for a server's error).
`wasmkeep_connect_failovers_total{change}` counts `primary` (a sentinel
binding's new connection went to another primary than the last),
`server` (a binding listing several servers moved to another),
`topology` (a cluster's map replaced by a different one) and `moved` (a
slot moved by `MOVED`); a
trace's `connect` span carries the binding, the kind and the outcome,
never a command or a reply.
