# Concepts

How actors behave: their addresses, their life, their data and how they talk to
each other. Read [What is WasmKeep?](../overview.md) first if you are new.
The examples are in TypeScript; every SDK has the same calls. Signatures are in
the [API reference](../reference/api.md).

| I want to | Read |
| --- | --- |
| Name an actor, or control who can create one | [Addresses](#addresses) |
| Know what runs when, and what is refused | [Events](#events), [Limits](#limits) |
| Create tables, delete an actor | [Life cycle](#life-cycle) |
| Save data | [Storage](#storage) |
| Do something later | [Alarms](#alarms) |
| Call another actor | [Calls between actors](#calls-between-actors) |
| Keep a connection open | [WebSockets](#websockets) |
| Add a page or an API | [The front](#the-front) |
| Pass a key or a setting | [Configuration and secrets](#configuration-and-secrets) |

## Addresses

```text
GET /actor/chat/lobby/history?limit=20
           class name  what the actor sees: GET /history?limit=20
```

- **Class:** one compiled component, with the name that you serve or deploy it
  under.
- **Name:** 1 to 256 bytes of text, without `/` or control characters. `.` and
  `..` are not allowed. Each name is a separate actor. Names in a URL are
  decoded: `room%201` is the actor `room 1`.
- **App and tenant:** an app belongs to a tenant, such as a team.
  `--app acme/shop` serves the app `shop` of the tenant `acme`. With `--actor`,
  the tenant is `default`. Your own customers are actor names, not tenants.

Classes, tenants and apps use lowercase letters, digits and `-`, start with a
letter, and have at most 64 bytes. Only the first `wasmkeep deploy` checks the
tenant and app names, so set secrets after it.

An actor reads its own address with `actors::self_address()` in Rust, or
`actors.selfAddress()` in TypeScript.

### Who can reach a class

A class of a [project file](../reference/project-file.md) is closed to clients
unless you open it. With `serve --actor`, it is open. Set `access` in
`wasmkeep.toml`, or use `--access CLASS=MODE`:

| Mode | A client can | If not |
| --- | --- | --- |
| `open` | reach any actor, and create one with a new name | |
| `existing` | reach actors that exist | `404`, and nothing is created |
| `existing:main,admin` | the same, and create the names in the list | `404` |
| `internal` | reach nothing. Only actors, alarms and the front can | `403` |

Paths under `/actor/` always go to actors. `/_wasmkeep/` is for the node itself,
such as `/_wasmkeep/ready`. All other paths get a [static
file](static-assets.md#which-file-is-served) if there is one, then go to [the
front](#the-front).

## Events

An event is anything that reaches an actor: a request, a WebSocket open, message
or close, an alarm, or a call from another actor.

- **An actor handles one event at a time, in order of arrival.** You need no
  locks.
- **Different actors run in parallel.** If one actor is too busy, split its work
  over several ([Busy actors](hot-actors.md)).
- **An event that crashes or passes a limit fails.** The caller gets a `500`. An
  open transaction is undone. The next event gets a fresh instance with the same
  database.
- **A client that leaves while its request waits** cancels it. This is so when
  the node had the whole request. An event that has started runs to its end.

When a node cannot run an event now, it says so:

| Status | Meaning | Do |
| --- | --- | --- |
| `429` | The actor's queue has 1,024 events | Slow down, or split the actor |
| `503` with `Retry-After: 1` | The bucket does not answer, or the node has no free place for one more actor, or it still fetches a newer version | Try again |
| `500` | A fault that a retry does not fix, or your code failed | Read the node's log |

A full node waits up to 250 ms for an idle actor to go to sleep before it
answers `503`. An alarm that finds no place tries again later. A WebSocket
message waits longer, then the socket closes with code 1013. See
[Troubleshooting](../operate/troubleshooting.md).

## Life cycle

```text
first event ─▶ on-init ─▶ in memory ──idle 30 s──▶ asleep
                  ▲          │  ▲                    │
          new version        │  └──── next event ◀───┘
          deployed           ▼
                        delete-self ─▶ gone (the next event starts a new actor)
```

- **`on-init`** runs before the first event, and again after new code. Create
  and change your tables here. Use `CREATE TABLE IF NOT EXISTS`, and keep a
  schema version in a table to guard `ALTER TABLE`. If it fails, the event
  fails, and it runs again with the next one.
- **In memory:** your variables stay between events. Treat them as a cache. You
  lose them when the actor sleeps, crashes, moves or gets a new version.
- **Asleep:** after 30 seconds without events (`--idle-timeout-secs`). The
  database, the alarm and the WebSockets stay.

### Delete an actor

- **`delete-self`** removes the database and the alarm when the event ends. The
  delete itself can be lost if the node dies.
- **`delete-self-durable`** deletes now, and returns when the delete is safe.
  Use it before you tell someone "deleted". Storage calls after it in the same
  event are refused.
- **`expire-after-idle = "7d"`** in `wasmkeep.toml` deletes actors that had no
  event for that long, and that have no alarm and no open WebSocket. It works
  only in a cluster, even with one node. A download through a [file](files.md)
  link is not an event, and the actor's files are deleted with it. See [Idle
  expiry](../operate/cluster-operations.md#idle-expiry).
- **An operator** can delete [one
  actor](../operate/cluster-operations.md#deleting-one-actor) or [a whole
  app](../operate/cluster-operations.md#deleting-an-app).

## Storage

Each actor has one SQLite database. Nothing else can read or write it.

This one sells the seats of a show, and never sells one twice:

```ts
import { defineActor, storage } from "@wasmkeep/sdk";

// One actor for each show. It sells each seat once.
export default defineActor({
  init() {
    storage.exec("CREATE TABLE IF NOT EXISTS seats (seat TEXT PRIMARY KEY, who TEXT)");
  },

  fetch(req) {
    const { seat, who } = req.json() as { seat: string; who: string };
    // Nothing else runs in this actor between the check and the write.
    const [taken] = storage.query("SELECT who FROM seats WHERE seat = ?", seat);
    if (taken && taken.who !== who) return { status: 409, body: "taken\n" };
    storage.execDurable("INSERT OR IGNORE INTO seats (seat, who) VALUES (?, ?)", seat, who);
    return "yours\n";
  },
});
```

| Call | What it does |
| --- | --- |
| `query` | Returns rows. Use it for `INSERT ... RETURNING` too |
| `exec` | Runs a statement. Fast, but a crash can lose it |
| `exec-durable` | Runs a statement and returns when it is safe |
| `flush` | Returns when all earlier writes are safe |

**[What saved means](what-saved-means.md)** tells you which one to use, and how
a class can change it.

- **One statement for each call**, with `?` parameters.
- **A transaction stays inside one event.** Use `exec("BEGIN")`, your
  statements, then `exec-durable("COMMIT")`. If it is still open when the event
  ends, it is undone. Inside it, only the commit can be durable; anything else
  gives `not-allowed`.
- **Keep the text of a statement the same, and pass values with `?`.** A
  statement that comes again is then kept ready, which saves work in each
  request. But write a fixed limit in the text, such as `LIMIT 20`: for
  `LIMIT ?`, SQLite prepares the statement again each time.
- **A statement that returns rows must use `query`.** With `exec` it gives an
  error and writes nothing.
- **Not available:** `ATTACH`, extensions, `TEMP` tables, and pragmas that
  change state or touch files. The only virtual tables are `fts3`, `fts4`,
  `fts5` and `rtree`.

Past one of these limits you get `quota-exceeded`:

| Limit | Default |
| --- | --- |
| One database | 1 GB. Reads still work |
| One text or blob value | 16 MiB |
| The result of one `query` | 16 MiB, with some overhead for each row and cell. Read big results in pages |
| One call: SQL, parameters and values | 32 MiB |
| Writes of one event | about 256 MB. Split bulk work over several events, with an alarm |
| CPU of all SQL in one event | 2 s (`--sql-cpu-budget-ms`) |

Any call to the host is limited to 36 MiB of strings and lists. Past that, the
event fails.

## Alarms

Each actor has **one** alarm. `set-alarm(at)` replaces it. When it is due,
`on-alarm` runs as an event.

```ts
import { alarms, defineActor, storage } from "@wasmkeep/sdk";

// One actor for each reminder.
export default defineActor({
  init() {
    storage.exec("CREATE TABLE IF NOT EXISTS reminder (text TEXT, sent INTEGER DEFAULT 0)");
  },

  fetch(req) {
    storage.exec("INSERT INTO reminder (text) VALUES (?)", req.text());
    alarms.set(Date.now() + 60_000); // in one minute
    storage.flush(); // the row and the alarm are safe
    return "I will remind you\n";
  },

  alarm() {
    for (const row of storage.query("SELECT text FROM reminder WHERE sent = 0")) {
      console.log(`reminder: ${row.text}`); // here you would call an email API
    }
    storage.exec("UPDATE reminder SET sent = 1");
  },
});
```

- **An alarm fires at least once.** It can run twice after a crash, so [make it
  safe to repeat](what-saved-means.md#make-alarms-safe-to-repeat).
- **A failed alarm is tried again** after 1 second, then with longer pauses, up
  to 5 minutes. A new deploy or a changed secret wakes an actor that could not
  start.
- **It survives** sleep, restarts and moves. If the node dies, another node
  fires it 15 to 25 seconds after it was due, plus the time to restore the
  actor ([measured](../operate/failover-and-scaling.md#alarms): 24 s, and 36 s at
  worst).
- **Setting an alarm is not durable alone.** It is saved with the other writes
  of the event.
- **Inside `on-alarm`,** `get-alarm` returns nothing until you set a new one. If
  you set none, the alarm is done.

For several timers, keep them in a table, set the alarm to the first one, and
set it again in `on-alarm`. For cron-like work, use [scheduled
jobs](scheduled-jobs.md).

## Calls between actors

`actors.call("class/name", request)` sends a request to another actor of the
same app and waits for the answer. The caller handles no other event meanwhile.

- **Timeout:** the call gives up with `timeout` when 5 seconds of the caller's
  30 remain. The caller can still answer. The other actor may have done the
  work.
- **No calls in a circle:** if A calls B and B then calls A, the second call
  fails with `reentrant`. If both call each other at the same moment, they wait
  until `timeout`.
- **Several at once:** `calls::call_many` in Rust, or `actors.callMany` in
  TypeScript, sends up to 16 calls together. You get one result for each, in the
  same order. Do not let two of them call each other: they wait until the
  deadline.
- **Size:** a request or an answer has at most 16 MB. For `call_many`, all
  requests together have 16 MB, and all answers too.

**Who called?** Every SDK has [`caller()`](../reference/api.md#who-called): the
front, another actor, or a client outside. It reads the header
`x-wasmkeep-caller`, which clients cannot fake. Treat a request without it as
one from outside.

### Incarnations

An actor that is restored from a backup goes back in time. Its **incarnation**
lets others notice. It changes when an actor is restored, or deleted and used
again. A failover, a move, a restart or a deploy does not change it.

- On a call, `x-wasmkeep-caller-incarnation` is the caller's, and
  `x-wasmkeep-incarnation` is the called actor's own.
- An actor reads its own with `env.get("WASMKEEP_HOST_INCARNATION")`, in every
  event.

To act on a restore, store the value beside your data and compare it at the
start of an event. If it differs, the rows come from before.

The value is `<scope>.<n>`, such as `3f9a1c0e5b7d2a44.2`. `n` grows with each
`wasmkeep actor restore`. The scope changes when the actor is deleted, or when
the whole app is restored. Scopes have no order.

- **No value means "not known".** It is so in the first `on-init`, in the front,
  and after the actor deleted itself.
- **`.0` does not prove that an actor was never restored.** Compare with the
  value that you stored.
- **Copies made by hand are not noticed.** If you put back objects of the bucket
  or a data directory yourself, the value stays the same. Use
  `wasmkeep actor restore` or `wasmkeep backup restore`.

Names that start with `WASMKEEP_HOST_` are reserved. A restored actor can [wait
about 31 seconds](../operate/actor-data-access.md#while-a-restored-actor-waits)
before it runs.

## WebSockets

A client opens a WebSocket on the actor's path. The node holds it, not your
code, so it stays open while the actor sleeps. The next message wakes the actor.
The [chat server](../overview.md#a-chat-server-complete) is a whole example.

- **`on-websocket-open`** can refuse a client. The socket then closes with code
  1008 and your reason. No broadcast reaches a socket before you accept it.
- **`connections`** lists the sockets. To broadcast, loop over it.
- **`send`** puts a message in a queue. If the client reads too slowly (256
  messages or 4 MiB waiting), you get `backpressure` and that message is
  dropped.
- **When the actor moves,** its sockets close with code 1012. Clients must
  connect again. They can connect to any node.

| Limit | Default |
| --- | --- |
| Message from a client | 1 MiB. Larger closes the socket with 1009 |
| Sockets | 1,000 for an actor, 50,000 for a node. More get `503` |
| Silent client | Asked after 25 s, closed if there is no answer in 30 s |

The number of open files on the machine can lower these. [Socket
limits](../reference/socket-limits.md) has the options. For a large room, see
[Busy actors](hot-actors.md).

### Channels: several actors over one socket

A client that follows many rooms can use one socket for all. Each room is a
**channel**. To the actor, a channel is a normal socket.

1. In the browser, use `@wasmkeep/sdk/channels-client`. It offers the
   subprotocol `wasmkeep.channels.v1`.
2. In the front, accept the socket with `accept_channels` or `acceptChannels`.
   Name the paths that channels can use, and the headers that you want to see
   again.
3. For each channel, the front gets a request that `is_channel` or `isChannel`
   recognises. Check the user, then hand it off to an actor.

**Check access for each channel.** Accepting the socket gives access to nothing.
A kept cookie can expire, so check the session each time. Check `Origin` when
the socket opens. **A proxy does not see the path of a channel**, so a rule in
your proxy does not protect it.

- One slow channel does not stop the others. After 60 seconds without progress
  it closes with 1008 and `stalled`.
- One socket has at most 32 channels, one for each actor (a second gets `409`),
  and opens 4 at a time. Each counts as a socket session, and its open counts as
  a `GET` in the app's rate limits.
- Before a drain or a new front, the client hears `going`, and moves to a new
  socket within 30 seconds.
- If channels are off on the node, the client opens one plain socket for each
  actor.

[Channel limits](../reference/socket-limits.md#channels) · [Why it works this
way](../adr/0050-channels-several-actors-over-one-websocket.md)

## The front

The front is the app's door: a page, an API, sign-in. It gets every path outside
`/actor/` and `/_wasmkeep/` that is not a static file. **So sign-in in the front
does not protect your static files.** Each request runs in a new instance, so a
front keeps nothing. It calls actors for that.

Write one in Rust, TypeScript, Python, Go, C or Zig ([which
one](languages.md#which-language-for-a-front)). [Your first
app](../start/first-app.md) has a complete one.

This one sells the seats of the show [above](#storage):

```ts
import { actors, defineFront, unavailable } from "@wasmkeep/sdk/front";

// POST /book/A1 with a name asks the actor of tonight's show for that seat.
export default defineFront({
  fetch(req) {
    const [, page, seat] = req.path.split("/");
    const known = page === "book" && /^[A-Z][0-9]{1,2}$/.test(seat ?? "");
    if (req.method !== "POST" || !known) return { status: 404, body: "not found\n" };
    const who = req.text(); // a real app takes it from the session
    try {
      const answer = actors.call("show/tonight", {
        method: "POST",
        path: "/",
        body: JSON.stringify({ seat, who }),
      });
      return { status: answer.status, body: answer.text() };
    } catch (error) {
      return unavailable(error); // 503: try again
    }
  },
});
```

- **It can call `internal` classes.** So close your classes and let the front
  decide. Actors see it as `<tenant>/_front/main`. Nothing can call the front
  back.
- **Check a name from a URL before you call.** Each new name creates an actor
  and a database.
- **It has no storage, alarms or sockets of its own.** The clients for
  [key-value stores and queues](kv-and-queues.md), [workflows](workflows.md),
  [databases](../connect/connections.md) and big rooms work.
- **It can hand a WebSocket to an actor,** with `hand_off(class, name, path)`
  (`handOff`, `HandOff`, `wk_hand_off`). Test for `is_websocket` first. The
  class can stay `internal`. A refusal reaches the client as an HTTP error.
- **`unavailable(err)`** answers `503` with `Retry-After: 1` when a call failed
  or timed out. The call may still have run.
- **`x-wasmkeep-` headers belong to WasmKeep.** Those that a client sends, or
  that your front sets on its answer, are removed.

| Limit | Default |
| --- | --- |
| Time for one request, answer included | 30 s. A call to an actor stops 5 s before |
| CPU for one request | 50 ms (`--front-cpu-budget-ms`) |
| Requests at once on a node | a tenth of `--max-instances` (`--max-front-requests`). More get `503` with `Retry-After: 1` |
| Requests that wait on one actor | a quarter of those. More fail with `front busy: ...` |

**A client that sends its body slowly holds a place** for up to 30 seconds. Put
a proxy that buffers request bodies in front, such as nginx. See [Load balancer
and firewall](../deploy/front-door.md).

A front that you deploy gets its settings from the deploy, the app's secrets and
the node ([Deploying the front](../deploy/deploying.md#deploying-the-front)).

## Configuration and secrets

Actors read settings and keys with `env.get("NAME")`: `env::get` in Rust,
`env.get` in TypeScript and Python, `wasmkeep.Env` in Go, `wk_env` in C,
`wk.env` in Zig. A name that is not set gives nothing. `process.env` and
`std::env` are always empty.

There are three places to set a value. If a name is in several, the last one in
this table wins, and the log says so:

| Where | For | How |
| --- | --- | --- |
| The deploy | Values that are **not secret**. They are readable in the bucket | `config = "FILE"` in the project file, or `deploy --config CLASS=FILE` |
| The app's secrets | Keys and tokens. Sealed in the bucket | [`wasmkeep secrets set`](../deploy/deploying.md#secrets-in-the-bucket) |
| The node | One server, or values that must not be in the bucket | `serve --env CLASS=FILE` |

- The first two reach every node in a few seconds, with no restart. Rolling back
  the code never brings back an old secret.
- `--env` files are read once, at start. Give every node the same file. A file
  that other users can open is refused ([in a
  container](../deploy/where-to-run.md#secret-files-in-a-container)).
- A class sees only its own values. All its actors see the same ones.
- `requires = ["NAME"]` keeps a class from running without a value: it answers
  `503` until you set it.

A file has one `NAME=value` on each line. Use `chmod 600`:

```bash
# /etc/wasmkeep/hub.env
ADMIN_TOKEN=change-me
WEBHOOK_URL="https://hooks.slack.com/services/..."
```

A line that starts with `#` is a comment; a `#` later in a line is part of the
value. One pair of quotes around a value is removed. `$VAR` and escapes are not
interpreted.

## What an actor cannot do

An actor cannot read files, open sockets, see the node's environment, or reach
the actors of another app. It has two ways out: outbound HTTP, and the
[connections](../connect/connections.md) that the app declares.

### Outbound HTTP

**Only public addresses are allowed.** Private networks, loopback, cloud
metadata and the node's own addresses are refused, also when a name leads to
them. To call another actor, use `actors.call`, not your public URL.

| You see | Why | The operator can allow it with |
| --- | --- | --- |
| `destination-ip-prohibited`, or a name that does not resolve | The address is not public. Look at what the name resolves to | `serve --allow-outbound 10.1.0.0/16` |
| `HTTP-request-denied` | The port belongs to another protocol, such as mail (25, 465, 587) or SSH (22) | `serve --allow-outbound-port 587` |
| A certificate error | The certificate is not from a public authority | `serve --outbound-ca ca.pem`, for every actor of the node |

An actor can have 16 requests open at once, and a node 256. Each step waits at
most 30 seconds, or up to 60 if you ask. To send several at once, use [your
SDK's helper](languages.md#several-outbound-requests-at-once). A request ends
with its event: read the whole answer before you return.
[Security](../reference/security.md) has the exact rules.

## Clusters

Several nodes share one bucket. Each actor runs on one node at a time, and the
others forward to it. If that node dies, another one takes the actor after about
15 seconds and restores its data. No acknowledged durable write is lost, except
as [`peer-held` says](what-saved-means.md#what-peer-held-writes-can-lose).

- [When a server dies, and how it scales](../operate/failover-and-scaling.md)
- [How a cluster works](../operate/cluster.md)
- [Set up three nodes](../deploy/three-nodes.md)

## Limits

| For one event | Default | Change it |
| --- | --- | --- |
| CPU of your code | 50 ms. Waiting does not count | `--cpu-budget-ms` |
| CPU of SQL | 2 s | `--sql-cpu-budget-ms` |
| Total time, waiting included | 30 s | `ActorConfig::wall_per_event`, if you embed WasmKeep |
| Request body | 16 MB, then `413` | |
| Events waiting for one actor | 1,024, then `429` | |

You can answer without reading the request body: the node reads the rest and
drops it. One case differs. If a client sends `Expect: 100-continue` but does
not wait, and you read nothing, its upload is cut and it can miss your answer.

More: [storage](#storage), [WebSockets](#websockets), [the front](#the-front),
[known limits](../reference/limitations.md),
[security](../reference/security.md).
