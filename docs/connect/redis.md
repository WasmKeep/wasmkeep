# Redis and Valkey

Use your own Redis or Valkey from actors and the front, through a named
[connection](connections.md). One server, a cluster and Sentinel all work.
The node keeps the password and a pool of connections.

**There is no subscribe.** A message published in Redis cannot wake an actor.
[See what to do instead](#commands-that-are-refused).

Working apps: [`examples/redis`](../../examples/redis) in Rust and
[`examples/ts-redis`](../../examples/ts-redis) in TypeScript.

## Set it up

```toml
[connections.cache]
kind = "redis"
classes = ["sessions", "_front"]  # who may use it; "_front" is the front
pool = 5                          # connections per node
```

Put the URL in a private file named `url`, then save it as a secret:

```text
rediss://app:PASSWORD@redis.example.com:6379/0
```

```bash
wasmkeep secrets set --bucket s3://my-bucket/prod --app acme/shop \
  --key secrets.key --connection cache < url
```

[Set up a connection](connections.md#set-up-a-connection) has every step, with
`wasmkeep dev` and private networks.

| Key for Redis only | Values | What it does |
| --- | --- | --- |
| `mode` | `"cluster"` or `"sentinel"` | Reach [a cluster](#a-cluster), or a primary that [Sentinel](#sentinel) watches |
| `master` | A name | With `"sentinel"`: the name of the primary |

| Part of the URL | Meaning |
| --- | --- |
| `rediss://` or `redis://` | With TLS, or without. Without TLS works only inside an `--allow-connection` range, because the password travels as it is |
| `user:password@` or `:password@` | Optional. A user needs a password |
| Hosts | One, or up to eight separated by commas. The port is 6379 if you leave it out |
| `/0` to `/9999` | The database, 0 if you leave it out |

Nothing else is accepted, such as `?db=1`.

## Call it

| Call | What it does |
| --- | --- |
| `command` | Runs one command and returns its reply |
| `pipeline` | Sends up to 100 commands together. Other clients can run commands in between |
| `atomic` | Runs up to 100 commands as `MULTI` and `EXEC`, with nothing in between |

TypeScript:

```ts
import * as redis from "@wasmkeep/sdk/redis";

const set = redis.command("cache", ["SET", "session:42", "token", "NX", "EX", 3600]);
const token = redis.asString(redis.command("cache", ["GET", "session:42"]));
const replies = redis.pipeline("cache", [["INCR", "a"], ["GET", "b"]]);
const block = redis.atomic("cache", [["INCR", "visits"], ["EXPIRE", "visits", 60]]);
```

Rust:

```rust
use wasmkeep_sdk::redis;

let set = redis::command("cache", &["SET", "session:42", "token", "NX", "EX", "3600"])?;
let token = redis::command("cache", &["GET", "session:42"])?;
let replies = redis::pipeline("cache", &[&["INCR", "a"][..], &["GET", "b"]])?;
let block = redis::atomic("cache", &[&["INCR", "visits"][..], &["EXPIRE", "visits", "60"]])?;
```

<details>
<summary>Python, Go, C and Zig</summary>

```python
from wasmkeep import redis

redis.command("cache", ["SET", "session:42", "token", "NX", "EX", 3600])
token = redis.text(redis.command("cache", ["GET", "session:42"]))
visits, _ = redis.atomic("cache", [["INCR", "visits"], ["EXPIRE", "visits", 60]])
```

```go
// import "github.com/wasmkeep/wasmkeep/sdks/go/redis"
_, err := redis.Command("cache", "SET", "session:42", "token", "NX", "EX", 3600)
reply, err := redis.Command("cache", "GET", "session:42")
token, ok := redis.Text(reply)
replies, err := redis.Atomic("cache", redis.Cmd("INCR", "visits"), redis.Cmd("EXPIRE", "visits", 60))
```

C and Zig need the C SDK's `wasmkeep_connect.c` in the build.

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

</details>

- `pipeline` and `atomic` return one result for each command. If one fails,
  the others still ran.
- If the server refuses an `atomic` before it starts, for example for a wrong
  number of arguments, none of its commands ran.
- The node uses the RESP2 protocol.

### Commands that are refused

The node refuses commands that block a shared connection, change it for the
next caller, or manage the server. You get `not-allowed`, and nothing of the
call is sent.

| You want to | Refused | Use instead |
| --- | --- | --- |
| Take work from a list | `BLPOP`, `BRPOP`, `BLMOVE`, `BLMPOP`, `BRPOPLPUSH`, `BZPOPMIN`, `BZPOPMAX`, `BZMPOP` | `LPOP` or `LMOVE` from an [alarm](../build/concepts.md#alarms), or a WasmKeep [queue](../build/kv-and-queues.md#queues) |
| Wait for a stream | `XREAD` or `XREADGROUP` with `BLOCK` | The same without `BLOCK`, from an alarm |
| Receive messages | `SUBSCRIBE` and its family, `MONITOR` | Publish with `XADD` and read the stream from an alarm. Or let the publisher call the actor over HTTP |
| Run commands together | `MULTI`, `EXEC`, `DISCARD` | `atomic` |
| Write if nothing changed | `WATCH`, `UNWATCH` | A [script](#scripts). Or let one actor own the value |
| Use another database | `SELECT` | A second connection |
| Empty a database | `FLUSHDB`, `FLUSHALL`, `SWAPDB` | `SCAN` and `UNLINK` on your own keys. A cluster refuses `SCAN` |
| Change the connection | `AUTH`, `HELLO`, `CLIENT`, `RESET`, `QUIT`, `READONLY`, `READWRITE`, `ASKING`, `WAIT`, `WAITAOF` | Nothing: the node does it |
| Manage the server | `CONFIG`, `DEBUG`, `SHUTDOWN`, `SAVE`, `BGSAVE`, `BGREWRITEAOF`, `ACL`, `MODULE`, `CLUSTER`, `REPLICAOF`, `SLAVEOF`, `FAILOVER`, `SYNC`, `PSYNC`, `REPLCONF`, `MIGRATE`, `SENTINEL`, `SCRIPT KILL`, `SCRIPT DEBUG`, `FUNCTION KILL` | Your own Redis tools |
| Publish on `__sentinel__:` channels | `PUBLISH`, `SPUBLISH` | Nothing: these belong to Sentinel |

Everything else is sent as you wrote it, module commands too.

## Make a write safe to repeat

[An event can run again](connections.md#make-every-write-safe-to-repeat).

- For one value: `SET key value NX` writes once.
- For several changes: use a script. It checks the key and writes in one step.

```lua
if redis.call('SET', KEYS[1], '1', 'NX', 'EX', ARGV[1]) then
  return redis.call('INCR', KEYS[2])
end
return tonumber(redis.call('GET', KEYS[2]) or '0')
```

An `atomic` with `SET ... NX` and `INCR` is not enough: the `INCR` always runs.

Keep the keys, with `EX`, for as long as a client can send again. What a server
keeps after a restart depends on its own settings.

## What an error means

The [common errors](connections.md#what-an-error-means) apply. Redis adds:

| Error | What happened | Call again? |
| --- | --- | --- |
| `server`, for a command | The command did not run | After you fix the cause |
| `server`, for `EVAL`, `EVALSHA`, `FCALL` and their `_RO` forms | The script can have written before it failed | Only with a key |

Match on the first word: `WRONGTYPE`, `NOSCRIPT`, `BUSYGROUP`. The rest is the
node's own text. The server's message is
[in the node's log](connections.md#read-the-servers-own-message).

- In your own scripts, use only capital letters in an error's name, at most
  16. `MYAPP_LIMIT` becomes `ERR`, because of the `_`.
- **Do not use a password that is one word of capital letters.** A bad server
  could send it back as the first word of an error.
- **An `atomic` that is cut** ran whole or not at all.
- **`too-large` on an answer** means that the commands ran. Only the replies
  are lost.

## Scripts

`EVAL`, `EVALSHA`, `FCALL` and their `_RO` forms get `not-allowed` until the
Redis user is not able to run `MIGRATE` and `CLUSTER MEET`. A script could use
these two to make the server connect to any address. Remove them once, on the
server:

```text
ACL SETUSER app -migrate -cluster|meet
```

A URL without a user name uses the user `default`. It needs the same change.
Do not use `-@dangerous`: it also removes `ROLE`, which Sentinel needs.

A script that runs past the call's timeout goes on at the server, and other
clients wait for it.

## Several servers

Without a `mode`, the node uses the first host of the URL that answers.

**A failover can lose writes that Redis confirmed**, in a cluster and with
Sentinel: replication is asynchronous. Nothing tells the actor. If this
matters, set `min-replicas-to-write` on the primaries.

### A cluster

```toml
[connections.cache]
kind = "redis"
classes = ["sessions"]
mode = "cluster"
```

The hosts in the URL are only the first ones to ask. The node finds the others
and sends each command to the primary that holds its key. It never reads from
a replica. The database must be 0.

- **Allow every node of the cluster** with
  [`--allow-connection`](connections.md#which-addresses-a-node-may-reach). A
  node outside gives `not-allowed`.
- **All keys of an `atomic` must be in one slot.** Give them the same tag in
  braces: `{user42}:visits`, `{user42}:seen`.
- **A `pipeline` keeps its order only for keys of the same slot.** The node
  splits it between the servers.
- **`pool` counts the connections to all primaries together.** Set it to at
  least the number of primaries plus the calls that a node runs at once.
- **Refused here:** `KEYS`, `SCAN`, `DBSIZE`, `RANDOMKEY`, `SCRIPT LOAD`,
  `FUNCTION`, and every command whose keys the node does not know, such as
  module commands. Send `EVAL`, not `EVALSHA`: each server keeps its own
  scripts.
- **With TLS**, the certificates must hold the names that the cluster
  announces. Set `cluster-announce-hostname` and
  `cluster-preferred-endpoint-type hostname`, or put the IP addresses in the
  certificates.

When a slot moves, the node follows it. If it moves too often, the call answers
`unavailable`: nothing ran. If only a part of a `pipeline` ran, you get
`unknown-outcome`. Two cases give a `TRYAGAIN` error instead. A command of a
`pipeline` did not run. A script may have run.

Without `mode = "cluster"`, a cluster's `MOVED` comes back as an error that
tells you to set the mode.

### Sentinel

```toml
[connections.cache]
kind = "redis"
classes = ["sessions"]
mode = "sentinel"
master = "mymaster"   # the name that the sentinels use for the primary
```

The hosts in the URL are the sentinels. Write their port, usually 26379:

```text
redis://:PASSWORD@sentinel-1:26379,sentinel-2:26379,sentinel-3:26379/0
```

The node asks them for the primary, and asks again every two seconds while
calls come. When they name a new primary, it moves there. You restart nothing.

- **One password for all.** The sentinels and the servers must accept the same
  user and password. A sentinel without a password works too.
- **The user must be able to run `ROLE`.** The node uses it to check that a
  server is the primary.
- **Allow the sentinels, the primary and its replicas** with
  [`--allow-connection`](connections.md#which-addresses-a-node-may-reach). A
  replica can become the primary.
- **Protect the sentinels as well as the servers.** The node sends the
  password to the server they name. To limit it, list the servers in the
  connection's own
  [`allow-connection`](connections.md#limit-one-connection-to-some-addresses).
- **With TLS**, the primary's certificate must hold the address or the name
  that the sentinels give. For names, set `sentinel announce-hostnames yes`
  and `resolve-hostnames yes`.

| During the failover | The call gets |
| --- | --- |
| It had been sent | `unknown-outcome` |
| It had not been sent | `unavailable` |
| The server became a replica | A `READONLY` error. A command did not run. A script may have written |

## The Redis user

Give each app its own user, with only its keys, its channels and the commands
it needs:

```text
ACL SETUSER app reset on >PASSWORD ~app:* &app:* +@all -migrate -cluster|meet
```

`reset` removes what the user had before. In place of `+@all`, list your app's
commands, such as `+get +set`. Add what the node sends itself: `+select`,
`+multi +exec` for `atomic`, `+role` for Sentinel, and
`+cluster|shards +cluster|slots +asking +exists` for a cluster.

- **The refused commands are only a second lock.** They do not apply inside
  scripts, to module commands, or to commands that you renamed. The user's
  rights do.
- **The database number does not separate apps.** `MOVE`, `COPY ... DB` and a
  script reach the other databases, and all databases share the channels.
- **For code from other people**, use one server for each customer.
- On a server that sentinels watch, name the app's channels, as above. Never
  use `&*` there: a script could publish as a sentinel.

## Limits

| Limit | Value |
| --- | --- |
| Commands in a `pipeline` or `atomic` | 100 |
| Bytes of arguments in a call | 4 MiB |
| Values in an answer | 10,000, or a lower `max-rows`. Each value, list and list item counts as one |
| Bytes in an answer | 8 MiB, or a lower `max-bytes` |
| Time of a call | 2 s by default, or the timeout in the call's options. Never past the event's end |

Redis cannot stop a command. After a timeout, its connection still counts in
`pool` for 2 s. Set the server's `maxclients` above
[nodes x `pool`](connections.md#pools).

Waiting and the circuit breaker are in
[How connections work](connections.md#pools). A cluster has one breaker for all
its servers.
