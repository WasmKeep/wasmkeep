# API reference

<!-- Generated from crates/wasmkeep-wit/wit/actor.wit by crates/wasmkeep-wit/tests/api_reference.rs. Do not edit: run `WASMKEEP_BLESS=1 cargo nextest run -p wasmkeep-wit --test api_reference`. -->

`wasmkeep:actor@0.2.0`, the interface between WasmKeep and every actor, in any language. Each entry gives the WIT definition, then its name in each SDK ([Rust](../../crates/wasmkeep-sdk), [TypeScript](../../sdks/typescript), [Python](../../sdks/python), [Go](../../sdks/go), [C](../../sdks/c), [Zig](../../sdks/zig)). The SDKs add conveniences (typed rows, JSON, broadcast); see each SDK's README.

The `wasmkeep:actor` package: everything an actor can call on the host, and
everything the host calls on an actor.

An actor is addressed as `tenant/class/name`. One component implements one
class; each distinct name is an independent instance with its own SQLite
database. The host delivers events (requests, alarms) to an instance one at
a time, in arrival order: an actor never runs concurrently with itself.

Versioning: 0.x minor versions may break guests; every change comes with a
migration note (docs/adr). See docs/adr/0002-wasmkeep-actor-wit-v0.1.md and
docs/adr/0003-websockets-wit-v0.2.md.

## What an actor implements

HTTP requests arrive through the standard `wasi:http/incoming-handler` export (`handle`), which the TypeScript, Python, Go, C and Zig SDKs expose as their `fetch` handler and the Rust SDK as `http::Guest::handle`. The world adds:

### `on-init`

```wit
on-init: func() -> result<_, string>;
```

Runs before the first event an instance handles with this component
version: once for a new actor, and again after each deploy. Use it to
create or migrate tables. An error fails the event; it is retried with
the next event.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `Actor::on_init` | `init()` | `Actor.init` | `Actor.Init` | `wk_init` | `pub fn init` |

### `on-alarm`

```wit
on-alarm: func() -> result<_, string>;
```

Runs when the pending alarm is due. An error or trap schedules a retry.
The delivered alarm is consumed: once `on-alarm` succeeds it is
cleared, unless the handler set or cleared the alarm itself. What the
handler set stands, even the delivered time again (it runs again at
once); a `set-alarm` rolled back with its transaction does not count.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `Actor::on_alarm` | `alarm()` | `Actor.alarm` | `Actor.Alarm` | `wk_alarm` | `pub fn alarm` |

### `on-websocket-open`

```wit
on-websocket-open: func(conn: u64, path: string) -> result<_, string>;
```

A client upgraded a GET to `path` (the part after the actor's name,
with its query). Return an error to refuse it: the connection is then
closed with code 1008 and the error as reason. It runs before the host
answers the upgrade (101), so the client is connected only once the
actor has accepted it. What the actor sends meanwhile waits in the
socket's queue, with its usual cap (`backpressure` past 4 MiB). A
client that leaves before the 101 (or a node relaying for it, which
gives up after 30 s) still gets this event if it was already queued,
followed by `on-websocket-close` with code 1006.
A socket the app's front handed to the actor (ADR 0027) has the path
the front named, and a refusal reaches its client as an HTTP 403 with
the error as body instead.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `Actor::on_websocket_open` | `websocket.open()` | `Actor.websocket_open` | `Actor.Open` | `wk_ws_open` | `pub fn wsOpen` |

### `on-websocket-message`

```wit
on-websocket-message: func(conn: u64, msg: message);
```

A message arrived on one of this actor's connections.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `Actor::on_websocket_message` | `websocket.message()` | `Actor.websocket_message` | `Actor.Message` | `wk_ws_message` | `pub fn wsMessage` |

### `on-websocket-close`

```wit
on-websocket-close: func(conn: u64, code: u16, reason: string);
```

A connection closed (by the client, by `close`, or by the host).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `Actor::on_websocket_close` | `websocket.close()` | `Actor.websocket_close` | `Actor.Close` | `wk_ws_close` | `pub fn wsClose` |

## Interface `storage`

The actor's own SQLite database. Nothing else can read or write it.

Each call runs one statement. Outside an explicit transaction every
statement commits on its own. `BEGIN` ... `COMMIT` across several calls
within one event is allowed; a transaction still open when the event ends
(or traps) is rolled back. A statement that fails in a way that rolls the
open transaction back (it ran past its deadline or the event's SQL CPU
budget, say) ends that transaction: nothing of it is kept, and every
later storage statement of the event is refused with `not-allowed`
(but a `ROLLBACK`, which is what already happened, succeeds).

### `exec`

```wit
exec: func(sql: string, params: list<value>) -> result<u64, sql-error>;
```

Runs a statement that returns no rows; returns the number of rows
changed. Returns once the write is committed to the local database.
Its upload follows: when the event ends in a class with strict writes
(the default) or `peer-held` ones, behind later events in one with
batched or `gated` writes. In a class with `gated` writes nothing
that leaves the actor is sent before that upload is in the bucket.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `storage::exec` | `storage.exec` | `storage.exec` | `wasmkeep.Exec` | `wk_exec` | `wk.exec` |

### `exec-durable`

```wit
exec-durable: func(sql: string, params: list<value>) -> result<u64, sql-error>;
```

Like `exec`, but returns only once the write is durable: replicated to
the bucket when the node has one, fsynced locally when it does not.
Not so in a class with `gated` writes: there it returns once the
write is committed on this node, as `exec` does, and the bucket may
not have it yet. The host instead holds back everything that leaves
the actor (its answer, a call, a request, a message, a file) until
the bucket has the write. Code that must know that the bucket has it
calls `flush`.
Inside a transaction it takes only `COMMIT` (or `END`), and makes the
whole transaction durable; any other statement there is refused with
`not-allowed` before it runs. Outside one it does not take a
statement that opens or controls a transaction (`BEGIN`, `SAVEPOINT`):
run those with `exec`. `internal` means the write is committed here
but not known to be durable: fail the request. In a class with strict
writes replication then stopped, and the actor is restored from the
bucket by its next event. In one with batched writes it is `exec`
then `flush`, and its `internal` means what `flush`'s does. In one
with `peer-held` writes it returns once another node of the cluster
(the tenure's witness) holds the write fsynced, the bucket's upload
following; a tenure without a witness, or whose witness stopped
answering, waits for the bucket as a strict class does. Such a write
is lost only if this node and the witness are both lost before its
upload lands. In one with `gated` writes an upload that fails is not
reported here, since the call returned before it: whoever waits for
the event's answer is told that its outcome is unknown.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `storage::exec_durable` | `storage.execDurable` | `storage.exec_durable` | `wasmkeep.ExecDurable` | `wk_exec_durable` | `wk.execDurable` |

### `query`

```wit
query: func(sql: string, params: list<value>) -> result<rows, sql-error>;
```

Runs a statement and returns its rows.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `storage::query` | `storage.query` | `storage.query` | `wasmkeep.Query` | `wk_query` | `wk.query` |

### `delete-self`

```wit
delete-self: func();
```

Deletes this actor: its database is removed once the current event
ends, and its pending alarm is cleared. The next event to this address
starts a fresh actor.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `storage::delete_self` | `storage.deleteSelf` | `storage.delete_self` | `wasmkeep.DeleteSelf` | `wk_delete_self` | `wk.deleteSelf` |

### `delete-self-durable`

```wit
delete-self-durable: func() -> result<_, sql-error>;
```

Deletes this actor now, and returns only once the delete is
durable: recorded in the bucket when the node has one (the next
event, wherever it runs, starts a fresh actor), the files removed
and fsynced when it does not. Its pending alarm is cleared. Later
storage calls in the same event are refused with `not-allowed`;
`get-alarm` then returns none, and `set-alarm` and `clear-alarm` do
nothing. Refused with `not-allowed` inside an open transaction,
changing nothing. `internal` means the delete is not known to be
durable (it may still land): the actor is restored from the bucket
by its next event, and calling this again is safe.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `storage::delete_self_durable` | `storage.deleteSelfDurable` | `storage.delete_self_durable` | `wasmkeep.DeleteSelfDurable` | `wk_delete_self_durable` | `wk.deleteSelfDurable` |

### `flush`

```wit
flush: func() -> result<_, sql-error>;
```

Returns once every write this actor committed before the call is
durable: in the bucket, uploaded while this node held the actor, when
the node has one; fsynced locally when it does not. Refused with
`not-allowed` inside an open transaction. `internal` means what was
committed since the last durable point is not known to be durable:
fail the request. A message starting `not durable: still uploading`
means the wait ran out while the upload went on: the writes stay
committed here, later events see them, and they usually become
durable soon after. Any other `internal` means replication stopped:
the actor's state is then whatever the bucket holds. Its meaning does
not change in a class with `peer-held` writes: it waits for the
bucket, which is how such a class asks for the bucket by name. Nor
does it change in one with `gated` writes, where it is the call
that waits for the bucket.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `storage::flush` | `storage.flush` | `storage.flush` | `wasmkeep.Flush` | `wk_flush` | `wk.flush` |

## Interface `alarms`

One pending alarm per actor. Alarms survive restarts and fire at least
once: an `on-alarm` that fails or traps is retried, so handlers must be
idempotent.

### `set-alarm`

```wit
set-alarm: func(at: u64);
```

Schedules `on-alarm` at `at` (milliseconds since the Unix epoch),
replacing any pending alarm. A time in the past fires as soon as
possible.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `alarms::set_alarm` | `alarms.set` | `alarms.set` | `wasmkeep.SetAlarm` | `wk_alarm_set` | `wk.setAlarm` |

### `get-alarm`

```wit
get-alarm: func() -> option<u64>;
```

The pending alarm time, if any. Inside `on-alarm` the alarm being
delivered is consumed: none until the handler calls `set-alarm` or
`clear-alarm`, then what it set (none after a clear).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `alarms::get_alarm` | `alarms.get` | `alarms.get` | `wasmkeep.GetAlarm` | `wk_alarm_get` | `wk.getAlarm` |

### `clear-alarm`

```wit
clear-alarm: func();
```

Cancels the pending alarm, if any.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `alarms::clear_alarm` | `alarms.clear` | `alarms.clear` | `wasmkeep.ClearAlarm` | `wk_alarm_clear` | `wk.clearAlarm` |

## Interface `actors`

Calls between actors of the same app.

### `request` (record)

A fully buffered request, delivered to the callee's
`wasi:http/incoming-handler` like any other request.

| Field | |
| --- | --- |
| `method: string` |  |
| `path: string` | Path and query, starting with `/`. |
| `headers: list<tuple<string, string>>` |  |
| `body: list<u8>` |  |

### `response` (record)

| Field | |
| --- | --- |
| `status: u16` |  |
| `headers: list<tuple<string, string>>` |  |
| `body: list<u8>` |  |

### `call-error` (variant)

| Case | |
| --- | --- |
| `invalid-address(string)` | The address is not `class/name`, or the class does not exist. |
| `reentrant` | The call would re-enter an actor already waiting in this call chain (including the caller itself), which would deadlock. |
| `too-large` | The request or response exceeded the body limit (16 MB), or the request has more than 96 headers or more than 62 KiB of path and headers together (each header counted as its name, its value and 4 bytes). |
| `timeout` | The callee did not answer by the caller's call deadline. |
| `failed(string)` | The callee trapped, or the host could not deliver the call; also a call chain longer than 16 callers, the caller included. |

### `actor-address` (record)

An actor's address. Within a tenant, `class/name` is what `call`
takes; the name is decoded (any text without `/` or control characters).

| Field | |
| --- | --- |
| `tenant: string` |  |
| `class: string` |  |
| `name: string` |  |

### `call`

```wit
call: func(address: string, request: request) -> result<response, call-error>;
```

Sends `request` to the actor at `address` (`class/name`, within the
caller's tenant) and waits for its response. The caller's own event
stays in progress meanwhile: other events to the caller wait.

The callee sees `x-wasmkeep-caller: <tenant>/<class>/<name>`, the name
percent-encoded (every byte but ASCII letters, digits and `-._~`), so
`room 1` arrives as `room%201`. A call from the app's front arrives
with `x-wasmkeep-caller: <tenant>/_front/main`, which is never an
actor (`_front` is not a class). The host removes that header from
requests coming from outside, so the callee can trust it.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `actors::call` | `actors.call` | `actors.call` | `wasmkeep.Call` | `wk_call` | `wk.call` |

### `self-address`

```wit
self-address: func() -> actor-address;
```

This actor's own address: an actor does not otherwise know its name
or class (requests arrive with `/actor/<class>/<name>` removed, and
alarms carry nothing). For links to itself, for telling other actors
who it is, and for anything keyed by its name.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `actors::self_address` | `actors.selfAddress` | `actors.self_address` | `wasmkeep.SelfAddress` | `wk_self_address` | `wk.selfAddress` |

## Interface `calls`

Several calls between actors at once (docs/adr/0025-calling-several-actors-at-once.md).

### `call-many`

```wit
call-many: func(calls: list<tuple<string, request>>) -> list<result<response, call-error>>;
```

Sends each request to its actor (`class/name`, within the caller's
tenant), all at once, and waits until every one has answered or the
batch's deadline passed. Returns one result per entry, in input
order. Each entry is an `actors.call`: the same caller value, chain,
routing and errors, so an entry naming the caller or an actor waiting
in its chain is `reentrant`. The caller's event stays in progress
meanwhile, and each callee still runs its events one at a time: no
order between entries is promised, even to one callee. Entries to the
same actor are allowed; each is its own call.

Limits, for the batch as a whole:
- at most 16 entries: a longer batch starts no call, and every entry
  is `failed("too many calls: ...")`;
- one deadline, the caller's (its event's wall less a margin kept
  to answer, or a front's call deadline): an entry still waiting then is
  `timeout`, and the others keep their answers;
- request bodies together at most 16 MB (else every entry is
  `too-large` and none starts), responses together at most 16 MB
  (an entry whose answer would pass it is `too-large`).

Entries of one batch are not in each other's chain: if two callees
of a batch call each other, both wait until their deadline and end
in `timeout`.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `calls::call_many` | `actors.callMany` | `actors.call_many` | `wasmkeep.CallMany` | `wk_call_many` | `wk.callMany` |

## Interface `websockets`

WebSocket connections to this actor.

The host accepts upgrades on the actor's path and owns the sockets, so a
connection stays open while the actor hibernates; the next message wakes
it. A connection id is only valid in the actor it was opened on.

### `message` (variant)

A WebSocket message.

| Case | |
| --- | --- |
| `text(string)` |  |
| `binary(list<u8>)` |  |

### `send-error` (variant)

| Case | |
| --- | --- |
| `unknown-connection` | The connection is closed, or belongs to another actor. |
| `backpressure` | The client is not reading fast enough; the message was dropped. |

### `send`

```wit
send: func(conn: u64, msg: message) -> result<_, send-error>;
```

Queues `msg` on the connection.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `websockets::send` | `sockets.send` | `sockets.send` | `wasmkeep.Send, wasmkeep.SendBinary` | `wk_send, wk_send_binary` | `wk.send, wk.sendBinary` |

### `close`

```wit
close: func(conn: u64, code: u16, reason: string);
```

Closes the connection with a close code (1000 = normal) and reason.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `websockets::close` | `sockets.close` | `sockets.close` | `wasmkeep.Close` | `wk_close` | `wk.close` |

### `connections`

```wit
connections: func() -> list<u64>;
```

This actor's open connections, oldest first.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `websockets::connections` | `sockets.connections` | `sockets.connections` | `wasmkeep.Connections` | `wk_connections` | `wk.connections` |

## Interface `env`

Configuration and secrets the operator gives an actor class: an API
key, a webhook URL, a feature flag. Values come, by name, last wins,
from the deployed version's plain configuration (`wasmkeep deploy
--config CLASS=FILE`), the app's secrets sealed in the bucket (`wasmkeep
secrets set`), and files on the node (`wasmkeep serve --env CLASS=FILE`),
never from the component. They are the same for every actor of the class
and read-only, and change only between events, never during one: when a
deploy or a secrets change lands (the next event runs in a new instance)
or the node restarts.

### `get`

```wit
get: func(name: string) -> option<string>;
```

The value of `name`, or none if it is not set.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `env::get` | `env.get` | `env.get` | `wasmkeep.Env` | `wk_env` | `wk.env` |

## Interface `http-stream`

Read an outbound answer during this event. Choose bytes or events once.

### `kind` (enum)

| Case | |
| --- | --- |
| `not-allowed` |  |
| `unavailable` |  |
| `timeout` |  |
| `unknown-outcome` |  |
| `invalid-request` |  |
| `too-large` |  |

### `sent` (enum)

| Case | |
| --- | --- |
| `no` |  |
| `maybe` |  |

### `failure` (record)

| Field | |
| --- | --- |
| `kind: kind` |  |
| `sent: sent` |  |
| `bytes-read: u32` | Body bytes consumed, including partial events. |

### `head` (record)

| Field | |
| --- | --- |
| `handle: u64` |  |
| `status: u16` |  |
| `headers: list<tuple<string, string>>` |  |

### `server-event` (record)

| Field | |
| --- | --- |
| `event: string` |  |
| `data: string` |  |
| `id: string` |  |
| `retry: option<u32>` |  |

### `open`

```wit
open: func(method: string, url: string, headers: list<tuple<string, string>>, body: list<u8>, timeout-ms: u32, limit: u32) -> result<head, failure>;
```

Zero selects 10 seconds per wait and 16 MiB total. The limit can only be lowered.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `http::open` | `http.open` | `http_stream.open` | `wasmkeep.Open` | `wk_http_open` | `wk.open` |

### `read`

```wit
read: func(handle: u64) -> result<option<list<u8>>, failure>;
```

Collect up to 200 ms or 64 KiB. An empty list is idle. None ends the stream.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `http::Answer::read` | `http.Answer.read` | `http_stream.Answer.read` | `wasmkeep.Answer.Read` | `wk_http_read` | `wk.Answer.read` |

### `events`

```wit
events: func(handle: u64) -> result<option<list<server-event>>, failure>;
```

Same wait. Return whole events. A block over 64 KiB fails with too-large.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `http::Answer::events` | `http.Answer.events` | `http_stream.Answer.events` | `wasmkeep.Answer.Events` | `wk_http_events` | `wk.Answer.events` |

### `close`

```wit
close: func(handle: u64);
```

Release the connection and discard any unread data. Safe to repeat.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `http::Answer::close` | `http.Answer.close` | `http_stream.Answer.close` | `wasmkeep.Answer.Close` | `wk_http_close` | `wk.Answer.close` |

## Interface `webhook`

Authenticate a webhook before parsing its body. Actors and fronts can
use this interface. It keeps no record of earlier deliveries.

### `format` (variant)

The first two forms name the signature header.

| Case | |
| --- | --- |
| `hex(string)` | sha256= and 64 hex digits. Sign the raw body. |
| `timestamped(string)` | t=seconds,v1=hex. Sign the timestamp, a dot and the body. |
| `standard` | Standard Webhooks. Sign id.timestamp.body with the decoded base64 key. |

### `verified` (record)

| Field | |
| --- | --- |
| `id: option<string>` | The signed webhook-id for Standard Webhooks. |
| `timestamp: option<u64>` | Signed Unix seconds for timestamped and standard. |

### `reason` (enum)

For the log only. Return 401 without the reason.

| Case | |
| --- | --- |
| `no-signature` |  |
| `malformed` |  |
| `no-match` |  |
| `too-old` |  |
| `too-far-in-the-future` |  |
| `bad-secret` |  |

### `verify`

```wit
verify: func(body: list<u8>, headers: list<tuple<string, list<u8>>>, secrets: list<string>, scheme: format, tolerance: option<u32>) -> result<verified, reason>;
```

Check the raw body and all occurrences of the required headers.
Supply one to eight secrets. Any may match any of up to 16 tags.
The host checks signed Unix seconds against its clock. The default
tolerance is 300 seconds in either direction.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `webhook::verify` | `webhook.verify` | `webhook.verify` | `webhook.Verify` | `wk_webhook_verify` | `wk.webhook.verify` |

## Interface `blobs`

Files kept in the app's part of the bucket, or on the node's disk
without one, in the caller's own namespace: an actor's, or the front's
(docs/adr/0030-files-and-static-assets.md). No call names a namespace:
the host derives it from where the code runs.

A key is 1 to 512 bytes of `[A-Za-z0-9._~-]` and `/`, in segments of at
most 255 bytes separated by single `/`, none empty, `.` or `..`, not
starting or ending with `/`; anything else is `invalid-key`. Calls wait
on the bucket or disk within the event's wall clock, are not part of the
database's transaction, and survive its rollback. Streams and uploads
still open when the event ends are closed and abandoned.

### `blob-info` (record)

| Field | |
| --- | --- |
| `key: string` |  |
| `size: u64` |  |
| `content-type: string` | As given when written; `application/octet-stream` if none was. |
| `etag: string` | The bucket's ETag, opaque: compare, never parse. |
| `modified-ms: u64` | Milliseconds since the epoch, by the bucket's clock. |

### `condition` (variant)

| Case | |
| --- | --- |
| `any` | Write whatever is there. |
| `absent` | Write only if no file has this key. |
| `etag(string)` | Write only if the file's ETag is this one. |

### `write-options` (record)

| Field | |
| --- | --- |
| `content-type: option<string>` | `type/subtype` with optional parameters, at most 256 bytes. |
| `condition: condition` |  |

### `disposition` (variant)

| Case | |
| --- | --- |
| `attachment(option<string>)` | Downloaded under this name, or the key's last segment. |
| `inline` | Shown by the browser: only for images, audio, video and plain text. |

### `download-options` (record)

| Field | |
| --- | --- |
| `expires-in-secs: option<u32>` | Default 300, at most 3,600. |
| `disposition: disposition` |  |

### `upload-options` (record)

| Field | |
| --- | --- |
| `size: u64` | The exact size the browser will send. |
| `content-type: string` |  |
| `expires-in-secs: option<u32>` | Default 900, at most 3,600. |

### `upload-link` (record)

What the browser must send: `method` to `url`, with exactly these
headers, and a body of exactly the size given.

| Field | |
| --- | --- |
| `url: string` |  |
| `method: string` |  |
| `headers: list<tuple<string, string>>` |  |
| `expires-at-ms: u64` |  |

### `listing` (record)

| Field | |
| --- | --- |
| `entries: list<blob-info>` |  |
| `next: option<string>` | Pass as `after` for the next page; none at the end. |

### `blob-error` (variant)

| Case | |
| --- | --- |
| `invalid-key(string)` |  |
| `too-large` | Past a size limit. |
| `quota-exceeded` | The app is over its stored-bytes limit. |
| `conflict` | The write's condition did not hold. |
| `not-allowed(string)` | Refused as asked (an inline link for an unsafe type, a write without a valid hold, a closed upload). |
| `unavailable(string)` | The bucket or disk failed or did not answer in time: not known to have happened. Safe to retry. |

### `upload` (resource)

### `head`

```wit
head: func(key: string) -> result<option<blob-info>, blob-error>;
```

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `blobs::head` | `blobs.head` | `blobs.head` | `blobs.Head` | `wk_blobs_head` | `wk.blobs.head` |

### `get`

```wit
get: func(key: string) -> result<option<tuple<blob-info, list<u8>>>, blob-error>;
```

The whole file, up to 16 MiB (else `too-large`; use `open-read`).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `blobs::get` | `blobs.get` | `blobs.get` | `blobs.Get` | `wk_blobs_get` | `wk.blobs.get` |

### `put`

```wit
put: func(key: string, body: list<u8>, options: write-options) -> result<blob-info, blob-error>;
```

Writes the whole file, up to 16 MiB. Returns once it is durable.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `blobs::put` | `blobs.put` | `blobs.put` | `blobs.Put` | `wk_blobs_put` | `wk.blobs.put` |

### `open-read`

```wit
open-read: func(key: string, range: option<tuple<u64, u64>>) -> result<option<tuple<blob-info, input-stream>>, blob-error>;
```

Streams a file, or the bytes `[start, start + length)` of it. At
most 16 streams are open at once (else `not-allowed`): a stream is
open until it is dropped or read to its end, and every stream closes
when the event ends.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `blobs::open_read` | `blobs.openRead` | `blobs.open_read` | `blobs.OpenRead` | `wk_blobs_open_read` | `wk.blobs.openRead` |

### `open-write`

```wit
open-write: func(key: string, options: write-options) -> result<upload, blob-error>;
```

Starts a streamed write; nothing is visible until `finish`. At most
16 are open at once (else `not-allowed`), and one left open is
abandoned when the event ends.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `blobs::open_write` | `blobs.openWrite` | `blobs.open_write` | `blobs.OpenWrite` | `wk_blobs_open_write` | `wk.blobs.openWrite` |

### `upload.body`

```wit
body: func(self: borrow<upload>) -> result<output-stream, blob-error>;
```

The stream to write the body to; only once.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `blobs::Writer::write (io::Write)` | `blobs.Writer.write` | `blobs.Writer.write` | `blobs.Writer.Write` | `wk_blobs_write` | `wk.blobs.Writer.write` |

### `upload.finish`

```wit
finish: static func(this: upload) -> result<blob-info, blob-error>;
```

Ends the body and makes the file durable, with its condition.
Dropping an upload without `finish` abandons it.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `blobs::Writer::finish` | `blobs.Writer.finish` | `blobs.Writer.finish` | `blobs.Writer.Finish` | `wk_blobs_writer_finish` | `wk.blobs.Writer.finish` |

### `delete`

```wit
delete: func(key: string) -> result<_, blob-error>;
```

Removes the file if it exists. Durable when it returns.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `blobs::delete` | `blobs.delete` | `blobs.delete` | `blobs.Delete` | `wk_blobs_delete` | `wk.blobs.delete` |

### `list`

```wit
list: func(prefix: string, after: option<string>, limit: u32) -> result<listing, blob-error>;
```

Files whose key starts with `prefix` as a string (`up` finds
`uploads/a`; `uploads/` finds what is under it), in key order,
after the key `after`, at most `limit` (1 to 1,000). `prefix` is
empty or over the key alphabet and may end with `/`; `after` is a
key.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `blobs::list, blobs::list_all` | `blobs.list, blobs.listAll` | `blobs.list, blobs.list_all` | `blobs.List, blobs.ListAll` | `wk_blobs_list, wk_blobs_list_all` | `wk.blobs.list, wk.blobs.listAll` |

### `link-download`

```wit
link-download: func(key: string, options: download-options) -> result<string, blob-error>;
```

A link a browser downloads the file from, without this code.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `blobs::link_download` | `blobs.linkDownload` | `blobs.link_download` | `blobs.LinkDownload` | `wk_blobs_link_download` | `wk.blobs.linkDownload` |

### `link-upload`

```wit
link-upload: func(key: string, options: upload-options) -> result<upload-link, blob-error>;
```

A link a browser uploads one new file to, without this code.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `blobs::link_upload` | `blobs.linkUpload` | `blobs.link_upload` | `blobs.LinkUpload` | `wk_blobs_link_upload` | `wk.blobs.linkUpload` |

## Interface `types`

Types shared by several interfaces.

### `value` (variant)

A SQL value, mapping one to one onto SQLite's storage classes.

| Case | |
| --- | --- |
| `null` |  |
| `integer(s64)` |  |
| `real(f64)` |  |
| `text(string)` |  |
| `blob(list<u8>)` |  |

### `rows` (record)

The result set of a query: column names, then one list of values per
row, in column order.

| Field | |
| --- | --- |
| `columns: list<string>` |  |
| `values: list<list<value>>` |  |

### `sql-error-kind` (enum)

Why a statement failed.

| Case | |
| --- | --- |
| `syntax` | The SQL did not parse, or referred to a missing table or column. |
| `constraint` | A constraint failed (UNIQUE, NOT NULL, CHECK, FOREIGN KEY). |
| `bind` | Parameter count or types do not match the statement. |
| `multiple-statements` | The text held more than one statement; send one at a time. |
| `quota-exceeded` | The database reached its size cap (default 1 GB); reads still work. |
| `not-allowed` | The statement tried something actors may not do (ATTACH, a PRAGMA outside the allowed set, loading extensions). |
| `internal` | The host failed (disk, I/O). The event should fail. |

### `sql-error` (record)

| Field | |
| --- | --- |
| `kind: sql-error-kind` |  |
| `message: string` | Human-readable detail, usually SQLite's own message. |

## `wasmkeep:connect@0.1.0`

The `wasmkeep:connect` package: connectors, the external databases and
brokers an app reaches through a pool the node keeps
(docs/adr/0032-external-databases-and-brokers.md).

The guest names a binding the app declares in `[connections]`; the node
holds the URL, its credentials included, and never hands it to the
guest. A package of its own, apart from `wasmkeep:actor`, so its value
types can change while connectors are young without touching the actor
package. Each later connector adds an interface, never a function to a
shipped one.

A component that imports nothing from this package links on a node of
any release; one that imports it is deployed only once every node of the
app carries connectors (the capability word `connect`), and one that
imports `redis`, `mysql`, `nats` or `postgres-transactions` only once
every node carries that connector too (the words `connect-redis`,
`connect-mysql`, `connect-nats` and `connect-postgres-transactions`).

## Interface `connect/types`

Errors every connector returns.

### `connect-error` (variant)

| Case | |
| --- | --- |
| `not-allowed(string)` | The binding does not exist, the caller's class is not listed, it has no URL, or the call is refused as asked (a statement that controls the transaction). |
| `unavailable(string)` | No byte of this call can have reached the server: no connection in time, the connect refused (unreachable, TLS, authentication), the node too busy, or the node no longer holds this actor. Safe to retry. |
| `timeout` | The deadline passed after the call was sent. Whatever the statement does may have happened, and may still happen. |
| `unknown-outcome(string)` | The connection broke when a byte of the call may already have left. Whatever the statement does may have happened. |
| `too-large` | The request or the answer passed a limit. A request over a limit is not sent. An answer over a limit: in `batch`, nothing is kept; in `query`, the statement ran and what it changed may have been kept, only its rows are lost. |

## Interface `connect/postgres`

PostgreSQL: one statement, or several in one transaction, on a pooled
connection.

### `value` (variant)

A value, as a parameter or in a row. Types without a case travel
as their text form (`text`), and Postgres casts a text parameter
where the statement says so (`$1::inet`).

| Case | |
| --- | --- |
| `null` |  |
| `boolean(bool)` |  |
| `int16(s16)` |  |
| `int32(s32)` |  |
| `int64(s64)` |  |
| `float32(f32)` |  |
| `float64(f64)` |  |
| `text(string)` |  |
| `bytea(list<u8>)` |  |
| `numeric(string)` | Exact decimal text: `-12.50`, `NaN`. |
| `uuid(string)` | `xxxxxxxx-xxxx-...`, lowercase. |
| `json(string)` | `json` and `jsonb`, as text. |
| `date(string)` | ISO 8601: `2026-11-14`, `13:05:00.25`. |
| `time(string)` |  |
| `timestamp(string)` | Without time zone, ISO 8601, microseconds. |
| `timestamptz(s64)` | Microseconds since the Unix epoch, UTC. |
| `other(tuple<u32, string>)` | A column of a type with no case above: its type OID and text. |

### `column` (record)

| Field | |
| --- | --- |
| `name: string` |  |
| `type-oid: u32` | The type OID, as Postgres sends it. |

### `rows` (record)

| Field | |
| --- | --- |
| `columns: list<column>` |  |
| `values: list<list<value>>` |  |

### `statement` (record)

| Field | |
| --- | --- |
| `sql: string` |  |
| `params: list<value>` |  |
| `rows: bool` | Answer rows (a `SELECT`, or `RETURNING`), else the count. |

### `outcome` (variant)

| Case | |
| --- | --- |
| `rows(rows)` |  |
| `changed(u64)` |  |

### `sql-error` (record)

| Field | |
| --- | --- |
| `sqlstate: string` | The SQLSTATE code: `23505` for a unique violation. |
| `message: string` |  |
| `detail: option<string>` |  |
| `statement: option<u32>` | The failed statement's index, in a batch. |

### `error` (variant)

| Case | |
| --- | --- |
| `sql(sql-error)` |  |
| `connect(connect-error)` |  |

### `options` (record)

| Field | |
| --- | --- |
| `timeout-ms: option<u32>` | Milliseconds; default 5,000, never past the event's deadline. |

### `query`

```wit
query: func(binding: string, sql: string, params: list<value>, options: options) -> result<rows, error>;
```

One statement that returns rows, on a pooled connection.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `pg::query` | `pg.query` | `pg.query` | `pg.Query` | `wk_pg_query` | `wk.pg.query` |

### `exec`

```wit
exec: func(binding: string, sql: string, params: list<value>, options: options) -> result<u64, error>;
```

One statement that returns no rows; returns the rows changed.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `pg::exec` | `pg.exec` | `pg.exec` | `pg.Exec` | `wk_pg_exec` | `wk.pg.exec` |

### `batch`

```wit
batch: func(binding: string, statements: list<statement>, options: options) -> result<list<outcome>, error>;
```

Several statements in one transaction, in order, with no code
between them: all kept, or none. One outcome per statement.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `pg::batch` | `pg.batch` | `pg.batch` | `pg.Batch` | `wk_pg_batch` | `wk.pg.batch` |

## Interface `connect/postgres-transactions`

PostgreSQL transactions across calls, within one event: `begin` lends
one pooled connection of a binding to the event, the statements run on
it with code between them, and `commit` or `rollback` ends it.

- One open transaction per event, across bindings: a second `begin` is
  `not-allowed`, and so is a `query`, `exec` or `batch` on the binding
  whose connection the event holds (it would wait on a connection the
  event itself keeps).
- It lives at most the binding's `transaction-timeout-ms` from `begin`
  (default 5,000, at most 10,000), and never past the event's deadline.
  Past it the node rolls it back and returns the connection, and every
  later call on it answers `timeout`.
- Dropped without `commit`, or still open when the event ends or
  traps, it is rolled back.
- A `commit` whose answer is lost answers `unknown-outcome`: the
  transaction may have been kept.
- Refused on a `read-only` binding, before anything is sent.
- The statements `postgres` refuses are refused here too, but for
  `SET LOCAL`, which lasts until the transaction ends.
- One call at a time: a call while another on the same transaction is
  in flight is `not-allowed`.

### `transaction` (resource)

An open transaction, on a connection lent to this event alone.
After `commit`, `rollback`, its timeout or the end of its event,
every call on it answers an error (`timeout` after its timeout,
`not-allowed` otherwise).

### `transaction.query`

```wit
query: func(self: borrow<transaction>, sql: string, params: list<value>, options: options) -> result<rows, error>;
```

One statement that returns rows, inside the transaction.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `pg::Transaction::query` | `Transaction.query` | `Transaction.query` | `pg.Transaction.Query` | `wk_pg_tx_query` | `wk.pg.Transaction.query` |

### `transaction.exec`

```wit
exec: func(self: borrow<transaction>, sql: string, params: list<value>, options: options) -> result<u64, error>;
```

One statement that returns no rows, inside the transaction;
returns the rows changed.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `pg::Transaction::exec` | `Transaction.exec` | `Transaction.exec` | `pg.Transaction.Exec` | `wk_pg_tx_exec` | `wk.pg.Transaction.exec` |

### `transaction.commit`

```wit
commit: func(self: borrow<transaction>) -> result<_, error>;
```

Commits, and returns the connection to the pool. A `sql` error
(a deferred constraint, or a transaction an earlier statement's
error aborted) means nothing was kept.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `pg::Transaction::commit` | `Transaction.commit` | `Transaction.commit` | `pg.Transaction.Commit` | `wk_pg_commit` | `wk.pg.Transaction.commit` |

### `transaction.rollback`

```wit
rollback: func(self: borrow<transaction>) -> result<_, error>;
```

Rolls back, and returns the connection to the pool.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `pg::Transaction::rollback` | `Transaction.rollback` | `Transaction.rollback` | `pg.Transaction.Rollback` | `wk_pg_rollback` | `wk.pg.Transaction.rollback` |

### `begin`

```wit
begin: func(binding: string, options: options) -> result<transaction, error>;
```

Begins a transaction on a connection of `binding`; `options` bound
the wait for a connection and the `BEGIN`.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `pg::begin` | `pg.begin` | `pg_transactions.begin` | `pg.Begin` | `wk_pg_begin` | `wk.pg.begin` |

## Interface `connect/redis`

Redis and Valkey: one command, several in one round trip, or several
run together as `MULTI` ... `EXEC`, on a pooled connection.

Refused with `not-allowed` before anything is sent, because they would
block a pooled connection or change it for the next caller: blocking
commands (`BLPOP`, `BRPOP`, `BLMOVE`, `BLMPOP`, `BRPOPLPUSH`,
`BZPOPMIN`, `BZPOPMAX`, `BZMPOP`, `XREAD` and `XREADGROUP` with
`BLOCK`, `WAIT`, `WAITAOF`), the subscribe family, `MULTI`, `EXEC`,
`DISCARD`, `WATCH`, `UNWATCH`, `SELECT`, `AUTH`, `HELLO`, `CLIENT`,
`MONITOR`, `RESET`, `QUIT`, `READONLY`, `READWRITE`, `ASKING`, the
replication ones (`SYNC`, `PSYNC`, `REPLCONF`), and the administrative
ones (`CONFIG`, `DEBUG`, `SHUTDOWN`, `REPLICAOF`, `SLAVEOF`,
`FAILOVER`, `FLUSHALL`, `FLUSHDB`, `SAVE`, `BGSAVE`, `BGREWRITEAOF`,
`ACL`, `MODULE`, `CLUSTER`, `SCRIPT KILL`, `FUNCTION KILL`),
`SCRIPT DEBUG` (it turns the connection's next script into a debugging
session), and an empty command. Scripts (`EVAL`, `FCALL`) are allowed: a script runs to
its end or to the call's timeout, after which the connection is closed.
Cluster redirections (`MOVED`, `ASK`) are not followed: they come back
as server errors.

A reply is read only after the server ran its command, so `too-large`
(an answer over the binding's caps) means the commands ran, `atomic`
ones included, and only their replies are lost.

### `node` (variant)

One node of a reply. A reply nests (an `EXEC`'s answer, a stream
entry, a script's table) and WIT cannot, so a reply is its nodes in
order: an `array(n)` or `map(n)` is followed by its n children (2n
for a map, key then value), each of which may itself be an array or
a map. The SDKs rebuild the tree.

The node speaks RESP2, where a reply is nil, a status, an integer,
a bulk string, an array or, inside an array, an error. `double`,
`boolean` and `map` are RESP3's, for a later release; a client
reads them already.

| Case | |
| --- | --- |
| `nil` |  |
| `status(string)` | A simple string: `OK`, `PONG`, `QUEUED`. |
| `integer(s64)` |  |
| `double(f64)` |  |
| `boolean(bool)` |  |
| `bulk(list<u8>)` | A bulk string, as the server stored it (not always UTF-8). |
| `array(u32)` |  |
| `map(u32)` |  |
| `error(string)` | An error inside an array, as a script's table can hold. An error as the whole reply is the call's `server` error instead. |

### `reply` (record)

| Field | |
| --- | --- |
| `nodes: list<node>` |  |

### `error` (variant)

| Case | |
| --- | --- |
| `server(string)` | The server answered an error: `WRONGTYPE ...`. |
| `connect(connect-error)` |  |

### `options` (record)

| Field | |
| --- | --- |
| `timeout-ms: option<u32>` | Milliseconds; default 2,000, never past the event's deadline. |

### `command`

```wit
command: func(binding: string, args: list<list<u8>>, options: options) -> result<reply, error>;
```

One command: `["SET", "k", "v", "NX"]`.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `redis::command` | `redis.command` | `redis.command` | `redis.Command` | `wk_redis_command` | `wk.redis.command` |

### `pipeline`

```wit
pipeline: func(binding: string, commands: list<list<list<u8>>>, options: options) -> result<list<result<reply, string>>, connect-error>;
```

Several commands in one round trip, in order, not atomic: another
client's command can run between two of them. One result each: its
reply, or the server's error. A refused command refuses the whole
call before anything is sent.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `redis::pipeline` | `redis.pipeline` | `redis.pipeline` | `redis.Pipeline` | `wk_redis_pipeline` | `wk.redis.pipeline` |

### `atomic`

```wit
atomic: func(binding: string, commands: list<list<list<u8>>>, options: options) -> result<list<result<reply, string>>, connect-error>;
```

Several commands as `MULTI` ... `EXEC` on one connection: run
together, with no other client's command between them. One result
each. As in Redis, a command that fails at run time does not undo
the others. None runs, and the call returns an error with the
server's first word, when the server refuses `MULTI` (`unavailable` for
a server loading or busy, else `not-allowed`) or a command while
queueing (`not-allowed`: a wrong number of arguments, no
permission, out of memory). `unknown-outcome` and `timeout` mean
the whole block ran or none of it did, never a part.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `redis::atomic` | `redis.atomic` | `redis.atomic` | `redis.Atomic` | `wk_redis_atomic` | `wk.redis.atomic` |

## Interface `connect/mysql`

MySQL and MariaDB: one statement, or several in one transaction, on a
pooled connection, as prepared statements over the binary protocol.

Refused with `not-allowed` before anything is sent, because they
control the transaction, the session the node keeps for the next
caller, or the server: a statement beginning with `START`, `BEGIN`,
`COMMIT`, `ROLLBACK`, `SAVEPOINT`, `RELEASE`, `XA`, `SET` (any
variable, `NAMES` and `TRANSACTION` included), `USE`, `LOCK`, `UNLOCK`,
`LOAD`, `HANDLER`, `PREPARE`, `EXECUTE`, `DEALLOCATE`, `RESET`,
`FLUSH`, `KILL`, `SHUTDOWN` or `RESTART`; one with an executable
comment (`/*!`, `/*M!`) before its first word; an empty statement; and
several statements in one string. In a `batch`, a statement MySQL
commits on its own (`CREATE`, `ALTER`, `DROP`, `RENAME`, `TRUNCATE`,
`GRANT`, `REVOKE`, …) is refused too, since it would end the batch's
transaction half way.

### `value` (variant)

A value, as a parameter or in a row.

| Case | |
| --- | --- |
| `null` |  |
| `int64(s64)` | `TINYINT` to `BIGINT`. |
| `uint64(u64)` | The same, `UNSIGNED`, and `YEAR`. |
| `float32(f32)` |  |
| `float64(f64)` |  |
| `decimal(string)` | `DECIMAL`, as exact decimal text: `-12.50`. |
| `text(string)` | `CHAR`, `VARCHAR`, `TEXT`, `ENUM` and `SET`, in any character set but `binary`. |
| `bytes(list<u8>)` | `BINARY`, `VARBINARY`, `BLOB`, `BIT`, and the spatial types (as MySQL stores them). |
| `json(string)` | `JSON`, as text. |
| `date(string)` | `2026-11-14`. MySQL's zero date is `0000-00-00`. |
| `time(string)` | `13:05:00.25`. A `TIME` is a duration: it may be negative and pass 24 hours (`-838:59:59`). |
| `datetime(string)` | `DATETIME` and `TIMESTAMP`, ISO 8601 without a zone, to the microsecond: `2026-11-14T13:05:00.25`. The node sets the session's time zone to UTC, so a `TIMESTAMP` reads in UTC. |

### `column` (record)

| Field | |
| --- | --- |
| `name: string` |  |
| `type-code: u8` | The column type, as MySQL sends it (`3` for `INT`, `253` for `VARCHAR`). |
| `flags: u16` | The column flags, as MySQL sends them (`32` is `UNSIGNED`). |

### `rows` (record)

| Field | |
| --- | --- |
| `columns: list<column>` |  |
| `values: list<list<value>>` |  |

### `statement` (record)

| Field | |
| --- | --- |
| `sql: string` |  |
| `params: list<value>` |  |
| `rows: bool` | Answer rows (a `SELECT`), else the count. |

### `changed` (record)

What a statement that returns no rows did.

| Field | |
| --- | --- |
| `rows: u64` | The rows the statement matched, as PostgreSQL counts them: an `UPDATE` that sets a row to the value it had counts it. |
| `last-insert-id: option<u64>` | The `AUTO_INCREMENT` value the statement generated (the first one, for several rows), if it generated one. |

### `outcome` (variant)

| Case | |
| --- | --- |
| `rows(rows)` |  |
| `changed(changed)` |  |

### `sql-error` (record)

| Field | |
| --- | --- |
| `code: u16` | The MySQL error number: `1062` for a duplicate key. |
| `sqlstate: string` | The SQLSTATE: `23000` for a duplicate key. |
| `message: string` |  |
| `statement: option<u32>` | The failed statement's index, in a batch. |

### `error` (variant)

| Case | |
| --- | --- |
| `sql(sql-error)` |  |
| `connect(connect-error)` |  |

### `options` (record)

| Field | |
| --- | --- |
| `timeout-ms: option<u32>` | Milliseconds; default 5,000, never past the event's deadline. |

### `query`

```wit
query: func(binding: string, sql: string, params: list<value>, options: options) -> result<rows, error>;
```

One statement that returns rows, on a pooled connection.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `mysql::query` | `mysql.query` | `mysql.query` | `mysql.Query` | `wk_mysql_query` | `wk.mysql.query` |

### `exec`

```wit
exec: func(binding: string, sql: string, params: list<value>, options: options) -> result<changed, error>;
```

One statement that returns no rows.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `mysql::exec` | `mysql.exec` | `mysql.exec` | `mysql.Exec` | `wk_mysql_exec` | `wk.mysql.exec` |

### `batch`

```wit
batch: func(binding: string, statements: list<statement>, options: options) -> result<list<outcome>, error>;
```

Several statements in one transaction, in order, with no code
between them: all kept, or none. One outcome per statement.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `mysql::batch` | `mysql.batch` | `mysql.batch` | `mysql.Batch` | `wk_mysql_batch` | `wk.mysql.batch` |

## Interface `connect/nats`

NATS: publish a message, or send a request and wait for one reply, on a
pooled connection. No subscription outlives a call.

Refused with `not-allowed` before anything is sent: a subject that is
empty, has an empty token, a space, a control character or a wildcard
(`*`, `>`), or begins with `$SYS.` or `_INBOX.` (the node owns the
reply subjects); a header name that is empty or has a `:`, a space or
a control character; a header value with a line break.

### `header` (record)

A message header. A name may come more than once.

| Field | |
| --- | --- |
| `name: string` |  |
| `value: string` |  |

### `publish-options` (record)

| Field | |
| --- | --- |
| `timeout-ms: option<u32>` | Milliseconds; default 2,000, never past the event's deadline. |
| `jetstream: bool` | Wait for the acknowledgement of the JetStream stream that holds the subject, and return it. Without it, `publish` returns once the server has the message (it answered a flush), which says nothing of a stream: the node does not ask whether the subject belongs to one. |

### `ack` (record)

A JetStream stream's acknowledgement of a published message.

| Field | |
| --- | --- |
| `stream: string` |  |
| `sequence: u64` |  |
| `duplicate: bool` | The stream already held a message with this `Nats-Msg-Id` within its duplicate window, and kept the earlier one. |

### `request-options` (record)

| Field | |
| --- | --- |
| `timeout-ms: option<u32>` | Milliseconds; default 2,000, never past the event's deadline. |

### `reply` (record)

| Field | |
| --- | --- |
| `headers: list<header>` |  |
| `payload: list<u8>` |  |

### `jetstream-error` (record)

| Field | |
| --- | --- |
| `code: u16` | The status code: `503`, `400`. |
| `err-code: u16` | JetStream's own error code: `10071` for a wrong last sequence. |
| `description: string` |  |

### `error` (variant)

| Case | |
| --- | --- |
| `server(string)` | The server refused the message: `Permissions Violation for Publish to "orders"`. |
| `no-responders` | The no-responders status. Retry only if your services never send a bare 503 themselves. |
| `jetstream(jetstream-error)` | The stream refused the message, and did not keep it. |
| `connect(connect-error)` |  |

### `publish`

```wit
publish: func(binding: string, subject: string, headers: list<header>, payload: list<u8>, options: publish-options) -> result<option<ack>, error>;
```

Publishes one message: `none` without `jetstream`, the stream's
acknowledgement with it. A message over the server's largest
payload is `too-large`, and not sent.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `nats::publish` | `nats.publish` | `nats.publish, nats.publish_to_stream` | `nats.Publish, nats.PublishToStream` | `wk_nats_publish, wk_nats_publish_to_stream` | `wk.nats.publish, wk.nats.publishToStream` |

### `request`

```wit
request: func(binding: string, subject: string, headers: list<header>, payload: list<u8>, options: request-options) -> result<reply, error>;
```

Publishes one message with a reply subject the node owns, and waits
for the first reply under the timeout (`timeout` if none came).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `nats::request` | `nats.request` | `nats.request` | `nats.Request` | `wk_nats_request` | `wk.nats.request` |

## Interface `connect/s3`

Objects in a bucket the app supplies. Keys are relative to the binding.

### `bucket-error` (record)

| Field | |
| --- | --- |
| `status: u16` |  |
| `code: string` |  |

### `error` (variant)

A conflict means the condition did not hold. A lost write has
unknown outcome. An unanswered read is unavailable and safe to repeat.

| Case | |
| --- | --- |
| `conflict` |  |
| `bucket(bucket-error)` |  |
| `connect(connect-error)` |  |

### `info` (record)

| Field | |
| --- | --- |
| `size: u64` |  |
| `content-type: option<string>` |  |
| `etag: option<string>` |  |
| `modified-ms: option<u64>` |  |

### `object` (record)

| Field | |
| --- | --- |
| `info: info` |  |
| `body: list<u8>` |  |

### `entry` (record)

| Field | |
| --- | --- |
| `key: string` |  |
| `size: u64` |  |
| `etag: option<string>` |  |
| `modified-ms: option<u64>` |  |

### `page` (record)

| Field | |
| --- | --- |
| `entries: list<entry>` |  |
| `next: option<string>` |  |

### `options` (record)

| Field | |
| --- | --- |
| `timeout-ms: option<u32>` |  |

### `byte-range` (record)

| Field | |
| --- | --- |
| `offset: u64` |  |
| `length: u64` |  |

### `get-options` (record)

| Field | |
| --- | --- |
| `range: option<byte-range>` |  |
| `timeout-ms: option<u32>` |  |

### `put-options` (record)

| Field | |
| --- | --- |
| `content-type: option<string>` |  |
| `if-absent: bool` |  |
| `if-match: option<string>` |  |
| `timeout-ms: option<u32>` |  |

### `list-options` (record)

| Field | |
| --- | --- |
| `after: option<string>` |  |
| `limit: option<u32>` |  |
| `timeout-ms: option<u32>` |  |

### `download-options` (record)

| Field | |
| --- | --- |
| `content-type: option<string>` |  |
| `content-disposition: option<string>` |  |
| `seconds: option<u32>` |  |
| `timeout-ms: option<u32>` |  |

### `upload-options` (record)

| Field | |
| --- | --- |
| `size: u64` |  |
| `content-type: string` |  |
| `seconds: option<u32>` |  |
| `timeout-ms: option<u32>` |  |

### `head`

```wit
head: func(binding: string, key: string, options: options) -> result<option<info>, error>;
```

Metadata, or none for a missing key.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `s3::head` | `s3.head` | `s3.head` | `s3.Head` | `wk_s3_head` | `wk.s3.head` |

### `get`

```wit
get: func(binding: string, key: string, options: get-options) -> result<option<object>, error>;
```

At most 16 MiB. Size is always the size of the whole object.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `s3::get` | `s3.get` | `s3.get` | `s3.Get` | `wk_s3_get` | `wk.s3.get` |

### `put`

```wit
put: func(binding: string, key: string, body: list<u8>, options: put-options) -> result<option<string>, error>;
```

Store up to 16 MiB. Returns the ETag if the bucket gave one.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `s3::put` | `s3.put` | `s3.put` | `s3.Put` | `wk_s3_put` | `wk.s3.put` |

### `delete`

```wit
delete: func(binding: string, key: string, options: options) -> result<_, error>;
```

Delete one key. A missing key is a success.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `s3::delete` | `s3.delete` | `s3.delete` | `s3.Delete` | `wk_s3_delete` | `wk.s3.delete` |

### `list`

```wit
list: func(binding: string, prefix: string, options: list-options) -> result<page, error>;
```

Up to 1,000 entries. Pass next as after for the next page.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `s3::list` | `s3.list` | `s3.list` | `s3.List` | `wk_s3_list` | `wk.s3.list` |

### `link-download`

```wit
link-download: func(binding: string, key: string, options: download-options) -> result<string, error>;
```

Sign a GET for 300 seconds by default, at most 3,600.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `s3::link_download` | `s3.linkDownload` | `s3.link_download` | `s3.LinkDownload` | `wk_s3_link_download` | `wk.s3.linkDownload` |

### `link-upload`

```wit
link-upload: func(binding: string, key: string, options: upload-options) -> result<string, error>;
```

Sign a PUT of this size and type for 900 seconds by default, at most 3,600.

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `s3::link_upload` | `s3.linkUpload` | `s3.link_upload` | `s3.LinkUpload` | `wk_s3_link_upload` | `wk.s3.linkUpload` |

## The clients

What the SDKs make of `actors.call`: the same call by the same name, as each language writes one. A type and a call cannot share a name in C, so a call that gives a `wk_queue_stats` is `wk_queue_get_stats`.

### Key-value

[The guide](../build/kv-and-queues.md).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `kv::Client::new` | `new kv.Client` | `kv.Client` | `kv.New` | `wk_kv_client` | `wk.kv.Client.init` |
| `kv::Client::get` | `kv.Client.get` | `kv.Client.get` | `kv.Client.Get` | `wk_kv_get` | `wk.kv.Client.get` |
| `kv::Client::get_fresh` | `kv.Client.getFresh` | `kv.Client.get_fresh` | `kv.Client.GetFresh` | `wk_kv_get_fresh` | `wk.kv.Client.getFresh` |
| `kv::Client::put` | `kv.Client.put` | `kv.Client.put` | `kv.Client.Put` | `wk_kv_put` | `wk.kv.Client.put` |
| `kv::Client::put_with` | `kv.Client.putWith` | `kv.Client.put_with` | `kv.Client.PutWith` | `wk_kv_put_with` | `wk.kv.Client.putWith` |
| `kv::Client::compare_and_set` | `kv.Client.compareAndSet` | `kv.Client.compare_and_set` | `kv.Client.CompareAndSet` | `wk_kv_compare_and_set` | `wk.kv.Client.compareAndSet` |
| `kv::Client::delete` | `kv.Client.delete` | `kv.Client.delete` | `kv.Client.Delete` | `wk_kv_delete` | `wk.kv.Client.delete` |
| `kv::Client::delete_if` | `kv.Client.deleteIf` | `kv.Client.delete_if` | `kv.Client.DeleteIf` | `wk_kv_delete_if` | `wk.kv.Client.deleteIf` |
| `kv::Client::list` | `kv.Client.list` | `kv.Client.list` | `kv.Client.List` | `wk_kv_list` | `wk.kv.Client.list` |
| `kv::Client::with_read_cache` | `kv.Client.withReadCache` | `kv.Client.with_read_cache` | `kv.Client.WithReadCache` | `wk_kv_with_read_cache` | `wk.kv.Client.withReadCache` |

### Key-value on a sharded map

[The guide](../build/kv-and-queues.md).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `kv::MapClient::new` | `new kv.MapClient` | `kv.MapClient` | `kv.NewMap` | `wk_kv_map_client` | `wk.kv.MapClient.init` |
| `kv::MapClient::get` | `kv.MapClient.get` | `kv.MapClient.get` | `kv.MapClient.Get` | `wk_kv_map_get` | `wk.kv.MapClient.get` |
| `kv::MapClient::put` | `kv.MapClient.put` | `kv.MapClient.put` | `kv.MapClient.Put` | `wk_kv_map_put` | `wk.kv.MapClient.put` |
| `kv::MapClient::put_with` | `kv.MapClient.putWith` | `kv.MapClient.put_with` | `kv.MapClient.PutWith` | `wk_kv_map_put_with` | `wk.kv.MapClient.putWith` |
| `kv::MapClient::compare_and_set` | `kv.MapClient.compareAndSet` | `kv.MapClient.compare_and_set` | `kv.MapClient.CompareAndSet` | `wk_kv_map_compare_and_set` | `wk.kv.MapClient.compareAndSet` |
| `kv::MapClient::delete` | `kv.MapClient.delete` | `kv.MapClient.delete` | `kv.MapClient.Delete` | `wk_kv_map_delete` | `wk.kv.MapClient.delete` |
| `kv::MapClient::delete_if` | `kv.MapClient.deleteIf` | `kv.MapClient.delete_if` | `kv.MapClient.DeleteIf` | `wk_kv_map_delete_if` | `wk.kv.MapClient.deleteIf` |
| `kv::MapClient::list` | `kv.MapClient.list` | `kv.MapClient.list` | `kv.MapClient.List` | `wk_kv_map_list` | `wk.kv.MapClient.list` |
| `kv::MapClient::last_answered` | `kv.MapClient.lastAnswered` | `kv.MapClient.last_answered` | `kv.MapClient.LastAnswered` | `wk_kv_map_last_answered` | `wk.kv.MapClient.lastAnswered` |
| `kv::MapClient::directory_class` | `kv.MapClient.directoryClass` | `kv.MapClient (directory_class=)` | `kv.MapClient.DirectoryClass` | `wk_kv_map (names.directory_class)` | `wk.kv.MapClient.directoryClass` |

### Queues

[The guide](../build/kv-and-queues.md).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `queue::Client::new` | `new queue.Client` | `queue.Client` | `queue.New` | `wk_queue_client` | `wk.queue.Client.init` |
| `queue::Client::send` | `queue.Client.send` | `queue.Client.send` | `queue.Client.Send` | `wk_queue_send` | `wk.queue.Client.send` |
| `queue::Client::send_delayed` | `queue.Client.sendDelayed` | `queue.Client.send_delayed` | `queue.Client.SendDelayed` | `wk_queue_send_delayed` | `wk.queue.Client.sendDelayed` |
| `queue::Client::send_batch` | `queue.Client.sendBatch` | `queue.Client.send_batch` | `queue.Client.SendBatch` | `wk_queue_send_batch` | `wk.queue.Client.sendBatch` |
| `queue::Client::lease` | `queue.Client.lease` | `queue.Client.lease` | `queue.Client.Lease` | `wk_queue_lease` | `wk.queue.Client.lease` |
| `queue::Client::ack` | `queue.Client.ack` | `queue.Client.ack` | `queue.Client.Ack` | `wk_queue_ack` | `wk.queue.Client.ack` |
| `queue::Client::retry` | `queue.Client.retry` | `queue.Client.retry` | `queue.Client.Retry, queue.Client.RetryAfter` | `wk_queue_retry, wk_queue_retry_after` | `wk.queue.Client.retry` |
| `queue::Client::settle` | `queue.Client.settle` | `queue.Client.settle` | `queue.Client.Settle` | `wk_queue_settle` | `wk.queue.Client.settle` |
| `queue::Client::stats` | `queue.Client.stats` | `queue.Client.stats` | `queue.Client.Stats` | `wk_queue_get_stats` | `wk.queue.Client.stats` |
| `queue::Client::dead_letters` | `queue.Client.deadLetters` | `queue.Client.dead_letters` | `queue.Client.DeadLetters` | `wk_queue_get_dead_letters` | `wk.queue.Client.deadLetters` |
| `queue::Client::dead_letters_after` | `queue.Client.deadLettersAfter` | `queue.Client.dead_letters_after` | `queue.Client.DeadLettersAfter` | `wk_queue_get_dead_letters_after` | `wk.queue.Client.deadLettersAfter` |
| `queue::Client::delete_dead_letters` | `queue.Client.deleteDeadLetters` | `queue.Client.delete_dead_letters` | `queue.Client.DeleteDeadLetters` | `wk_queue_delete_dead_letters` | `wk.queue.Client.deleteDeadLetters` |
| `queue::is_delivery` | `queue.isDelivery` | `queue.is_delivery` | `queue.IsDelivery` | `wk_queue_is_delivery` | `wk.queue.isDelivery` |
| `queue::handle_delivery` | `queue.handleDelivery` | `queue.handle_delivery` | `queue.HandleDelivery` | `wk_queue_handle_delivery` | `wk.queue.handleDelivery` |

### Workflows

[The guide](../build/workflows.md).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `workflow::Client::new` | `new workflow.Client` | `workflow.Client` | `workflow.New` | `wk_workflow_client` | `wk.workflow.Client.init` |
| `workflow::Client::start` | `workflow.Client.start` | `workflow.Client.start` | `workflow.Client.Start` | `wk_workflow_start` | `wk.workflow.Client.start` |
| `workflow::Client::status` | `workflow.Client.status` | `workflow.Client.status` | `workflow.Client.Status` | `wk_workflow_get_status` | `wk.workflow.Client.status` |
| `workflow::Client::send_event` | `workflow.Client.sendEvent` | `workflow.Client.send_event` | `workflow.Client.SendEvent` | `wk_workflow_send_event` | `wk.workflow.Client.sendEvent` |
| `workflow::Client::cancel` | `workflow.Client.cancel` | `workflow.Client.cancel` | `workflow.Client.Cancel` | `wk_workflow_cancel` | `wk.workflow.Client.cancel` |

### Directories

[The guide](../adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `directory::Client::new` | `new directory.Client` | `directory.Client` | `directory.New` | `wk_directory_client` | `wk.directory.Client.init` |
| `directory::Client::lookup` | `directory.Client.lookup` | `directory.Client.lookup` | `directory.Client.Lookup` | `wk_directory_lookup` | `wk.directory.Client.lookup` |
| `directory::Client::entries` | `directory.Client.entries` | `directory.Client.entries` | `directory.Client.Entries` | `wk_directory_entries` | `wk.directory.Client.entries` |
| `directory::point` | `directory.point` | `directory.point` | `directory.Point` | `wk_directory_point` | `wk.directory.point` |

### Counting trees

[The guide](../build/kv-and-queues.md).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `aggregate::Client::new` | `new aggregate.Client` | `aggregate.Client` | `aggregate.New` | `wk_aggregate_client` | `wk.aggregate.Client.init` |
| `aggregate::Client::add` | `aggregate.Client.add` | `aggregate.Client.add` | `aggregate.Client.Add` | `wk_aggregate_add` | `wk.aggregate.Client.add` |
| `aggregate::Client::add_durable` | `aggregate.Client.addDurable` | `aggregate.Client.add_durable` | `aggregate.Client.AddDurable` | `wk_aggregate_add_durable` | `wk.aggregate.Client.addDurable` |
| `aggregate::Client::read` | `aggregate.Client.read` | `aggregate.Client.read` | `aggregate.Client.Read` | `wk_aggregate_read` | `wk.aggregate.Client.read` |
| `aggregate::Client::list` | `aggregate.Client.list` | `aggregate.Client.list` | `aggregate.Client.List` | `wk_aggregate_list` | `wk.aggregate.Client.list` |
| `aggregate::Client::setup` | `aggregate.Client.setup` | `aggregate.Client.setup` | `aggregate.Client.Setup` | `wk_aggregate_setup` | `wk.aggregate.Client.setup` |
| `aggregate::Client::stats` | `aggregate.Client.stats` | `aggregate.Client.stats` | `aggregate.Client.Stats` | `wk_aggregate_get_stats` | `wk.aggregate.Client.stats` |

### Sharded maps: the admin

[The guide](../build/kv-and-queues.md).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `shard::Admin::new` | `new shard.Admin` | `shard.Admin` | `shard.NewAdmin` | `wk_shard_admin_of` | `wk.shard.Admin.init` |
| `shard::Admin::setup` | `shard.Admin.setup` | `shard.Admin.setup` | `shard.Admin.Setup` | `wk_shard_admin_setup` | `wk.shard.Admin.setup` |
| `shard::Admin::split` | `shard.Admin.split` | `shard.Admin.split` | `shard.Admin.Split` | `wk_shard_admin_split` | `wk.shard.Admin.split` |
| `shard::Admin::merge` | `shard.Admin.merge` | `shard.Admin.merge` | `shard.Admin.Merge` | `wk_shard_admin_merge` | `wk.shard.Admin.merge` |
| `shard::Admin::move_boundary` | `shard.Admin.moveBoundary` | `shard.Admin.move_boundary` | `shard.Admin.MoveBoundary` | `wk_shard_admin_move_boundary` | `wk.shard.Admin.moveBoundary` |
| `shard::Admin::cancel` | `shard.Admin.cancel` | `shard.Admin.cancel` | `shard.Admin.Cancel` | `wk_shard_admin_cancel` | `wk.shard.Admin.cancel` |
| `shard::Admin::summary` | `shard.Admin.summary` | `shard.Admin.summary` | `shard.Admin.Summary` | `wk_shard_admin_summary` | `wk.shard.Admin.summary` |
| `shard::Admin::source` | `shard.Admin.source` | `shard.Admin.source` | `shard.Admin.Source` | `wk_shard_admin_source` | `wk.shard.Admin.source` |
| `shard::Admin::sizes` | `shard.Admin.sizes` | `shard.Admin.sizes` | `shard.Admin.Sizes` | `wk_shard_admin_sizes` | `wk.shard.Admin.sizes` |
| `shard::Admin::status` | `shard.Admin.status` | `shard.Admin.status` | `shard.Admin.Status` | `wk_shard_admin_get_status` | `wk.shard.Admin.status` |
| `shard::Admin::check` | not planned | not planned | not planned | not planned | not planned |
| `shard::Admin::repair` | not planned | not planned | not planned | not planned | not planned |
| `shard::Admin::policy` | `shard.Admin.policy` | `shard.Admin.policy` | `shard.Admin.Policy` | `wk_shard_admin_policy` | `wk.shard.Admin.policy` |
| `shard::Admin::auto` | `shard.Admin.auto` | `shard.Admin.auto` | `shard.Admin.Auto` | `wk_shard_admin_auto` | `wk.shard.Admin.auto` |
| `shard::Admin::auto_off` | `shard.Admin.autoOff` | `shard.Admin.auto_off` | `shard.Admin.AutoOff` | `wk_shard_admin_auto_off` | `wk.shard.Admin.autoOff` |
| `shard::Admin::advice` | not planned | not planned | not planned | not planned | not planned |
| `shard::Admin::clear_aside` | not planned | not planned | not planned | not planned | not planned |

### Sharded maps: the operator

[The guide](../build/kv-and-queues.md).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `shard::operator::Operator::new` | `new shard.Operator` | `shard.Operator` | `shard.NewOperator` | `wk_map_operator_of` | `wk.shard.Operator.init` |
| `shard::operator::Operator::check` | `shard.Operator.check` | `shard.Operator.check` | `shard.Operator.Check` | `wk_map_operator_check` | `wk.shard.Operator.check` |
| `shard::operator::Operator::repair` | `shard.Operator.repair` | `shard.Operator.repair` | `shard.Operator.Repair` | `wk_map_operator_repair` | `wk.shard.Operator.repair` |
| `shard::operator::Operator::clear_aside` | `shard.Operator.clearAside` | `shard.Operator.clear_aside` | `shard.Operator.ClearAside` | `wk_map_operator_clear_aside` | `wk.shard.Operator.clearAside` |

### Big rooms

[The guide](../build/hot-actors.md).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `room::Client::new` | `new room.Client` | `room.Client` | `room.New` | `wk_room_client` | `wk.room.Client.init` |
| `room::Client::publish` | `room.Client.publish` | `room.Client.publish` | `room.Client.Publish` | `wk_room_publish` | `wk.room.Client.publish` |
| `room::Client::disconnect` | `room.Client.disconnect` | `room.Client.disconnect` | `room.Client.Disconnect` | `wk_room_disconnect` | `wk.room.Client.disconnect` |
| `room::Client::history` | `room.Client.history` | `room.Client.history` | `room.Client.History` | `wk_room_history` | `wk.room.Client.history` |
| `room::Rooms::serve` | `room.serve` | `room.serve` | `room.Serve` | `wk_rooms_serve` | `wk.room.serve` |
| `room::Rooms::disconnect` | `room.disconnect` | `room.disconnect` | `room.Disconnect` | `wk_rooms_disconnect` | `wk.room.disconnect` |
| `room::Client::history_json` | `room.Client.historyJSON` | `room.Client.history_json` | `room.Client.HistoryJSON` | `wk_room_history_json` | `wk.room.Client.historyJson` |

### Requests out

[The guide](../build/languages.md).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `http::fetch` | `http.fetch` | `http.fetch` | `wasmkeep.Fetch` | `wk_http_fetch` | `wk.fetch` |
| `http::fetch_all` | `http.fetchAll` | `http.fetch_all` | `wasmkeep.FetchAll` | `wk_http_fetch_all` | `wk.fetchAll` |

### Who called

[The guide](../build/concepts.md#calls-between-actors).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `front::caller` | `caller` | `wasmkeep.caller` | `wasmkeep.Request.Caller` | `wk_get_caller` | `wk.Request.caller` |
| `front::host` | `host` | `wasmkeep.host` | `wasmkeep.Request.Host` | `wk_host` | `wk.Request.host` |
| `front::scheme` | `scheme` | `wasmkeep.scheme` | `wasmkeep.Request.Scheme` | `wk_scheme` | `wk.Request.scheme` |
| `front::unavailable` | `unavailable` | `wasmkeep.unavailable` | `wasmkeep.Unavailable` | `wk_unavailable` | `wk.unavailable` |

### A database kept by one actor

[The guide](../connect/database.md).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `db::Client::new` | `new db.Client` | `db.Client` | `db.New` | `wk_db_client` | `wk.db.Client.init` |
| `db::Client::migrations` | `new db.Client` | `db.Client` | `db.Client.Migrations` | `wk_db` | `wk.db.Client.migrations` |
| `db::Client::migrate` | `db.Client.migrate` | `db.Client.migrate` | `db.Client.Migrate` | `wk_db_migrate` | `wk.db.Client.migrate` |
| `db::Client::query` | `db.Client.query` | `db.Client.query` | `db.Client.Query` | `wk_db_query` | `wk.db.Client.query` |
| `db::Client::exec` | `db.Client.exec` | `db.Client.exec` | `db.Client.Exec` | `wk_db_exec` | `wk.db.Client.exec` |
| `db::Client::batch` | `db.Client.batch` | `db.Client.batch` | `db.Client.Batch` | `wk_db_batch` | `wk.db.Client.batch` |
| `db::Client::read` | `db.Client.read` | `db.Client.read` | `db.Client.Read` | `wk_db_read` | `wk.db.Client.read` |

### Fronts

[The guide](../build/concepts.md#the-front).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `export_front!` | `defineFront` | `wasmkeep.Front` | `wasmkeep.ServeFront` | `wk_fetch` | `wk.front` |
| `front::is_websocket` | `isWebSocket` | `wasmkeep.is_websocket` | `wasmkeep.Request.IsWebSocket` | `wk_is_websocket` | `wk.Request.isWebSocket` |
| `front::hand_off` | `handOff` | `wasmkeep.hand_off` | `wasmkeep.HandOff` | `wk_hand_off` | `wk.handOff` |
| `front::is_channel_handshake` | `isChannelHandshake` | `wasmkeep.is_channel_handshake` | `wasmkeep.Request.IsChannelHandshake` | `wk_is_channel_handshake` | `wk.Request.isChannelHandshake` |
| `front::accept_channels` | `acceptChannels` | `wasmkeep.accept_channels` | `wasmkeep.AcceptChannels` | `wk_accept_channels` | `wk.acceptChannels` |
| `front::is_channel` | `isChannel` | `wasmkeep.is_channel` | `wasmkeep.Request.IsChannel` | `wk_is_channel` | `wk.Request.isChannel` |
| `room::Client::join` | `room.Client.join` | `room.Client.join` | `room.Client.Join` | `wk_room_join` | `wk.room.Client.join` |

### Tests in which a node dies

[The guide](../build/testing.md).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `test_kit::TestApp` | `TestApp` | `test_kit.TestApp` | `testkit.App` | `wk_test_app` | `test_kit.App` |
| `test_kit::TestApp::start` | `TestApp.start` | `test_kit.TestApp` | `testkit.Start` | `wk_test_start` | `test_kit.App.start` |
| `test_kit::Request::send_until_answered` | `TestApp.fetchUntilAnswered` | `test_kit.TestApp.send_until_answered` | `testkit.App.SendUntilAnswered` | `wk_test_send_until_answered` | `test_kit.App.sendUntilAnswered` |
| `test_kit::TestApp::node_dies` | `TestApp.nodeDies` | `test_kit.TestApp.node_dies` | `testkit.App.NodeDies` | `wk_test_node_dies` | `test_kit.App.nodeDies` |
| `test_kit::TestApp::node_dies_now` | `TestApp.nodeDiesNow` | `test_kit.TestApp.node_dies_now` | `testkit.App.NodeDiesNow` | `wk_test_node_dies_now` | `test_kit.App.nodeDiesNow` |
| `test_kit::TestApp::deaths` | `TestApp.deaths` | `test_kit.TestApp.deaths` | `testkit.App.Deaths` | `wk_test_deaths` | `test_kit.App.deaths` |
| `test_kit::every_death` | `everyDeath` | `test_kit.every_death` | `testkit.EveryDeath` | `wk_every_death` | `test_kit.everyDeath` |

### Named steps

[The guide](../build/named-steps.md).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `workflow::steps::init_handler` | not planned | `steps.init_handler` | `workflow.InitHandler` | `wk_step_init_handler` | `wk.workflow.initHandler` |
| `workflow::steps::handle` | not planned | `steps.handle` | `workflow.Handle` | `wk_step_handle` | `wk.workflow.handle` |
| `workflow::steps::Move::next` | not planned | `steps.next` | `workflow.Next` | `wk_step_next` | `wk.workflow.Step.next` |
| `workflow::steps::Move::sleep` | not planned | `steps.sleep` | `workflow.Sleep` | `wk_step_sleep` | `wk.workflow.Step.sleep` |
| `workflow::steps::Move::wait` | not planned | `steps.wait` | `workflow.Wait` | `wk_step_wait` | `wk.workflow.Step.wait` |
| `workflow::steps::Move::Done` | not planned | `steps.done` | `workflow.Done` | `wk_step_done` | `wk.workflow.Step.done` |
| `workflow::steps::Move::retry` | not planned | `steps.retry` | `workflow.Retry` | `wk_step_retry` | `wk.workflow.Step.retry` |
| `workflow::steps::Move::Fail` | not planned | `steps.fail` | `workflow.Fail` | `wk_step_fail` | `wk.workflow.Step.fail` |

### Replay workflows

[The guide](../build/workflows.md#write-a-workflow).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `workflow::Run` | `workflow.define` | not planned | not planned | not planned | not planned |
| `workflow::Run::step` | `workflow.Run.step` | not planned | not planned | not planned | not planned |
| `workflow::Run::try_step` | `workflow.Run.tryStep` | not planned | not planned | not planned | not planned |
| `workflow::Run::sleep` | `workflow.Run.sleep` | not planned | not planned | not planned | not planned |
| `workflow::Run::sleep_until` | `workflow.Run.sleepUntil` | not planned | not planned | not planned | not planned |
| `workflow::Run::wait_for_event` | `workflow.Run.waitForEvent` | not planned | not planned | not planned | not planned |

### Typed clients

[The guide](../build/typed-clients.md).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `contract!` | `defineContract` | if somebody asks | if somebody asks | not planned | not planned |
| `client::actor_client` | `actorClient` | if somebody asks | if somebody asks | not planned | not planned |
| `client::Client::call` | `Client.call` | if somebody asks | if somebody asks | not planned | not planned |
| `client::Client::batch` | `Client.batch` | if somebody asks | if somebody asks | not planned | not planned |
| `problem::response` | `problemResponse` | if somebody asks | if somebody asks | not planned | not planned |

### The classes that serve the patterns

[The guide](../build/kv-and-queues.md).

| Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- |
| `kv::MappedShard` | not planned | not planned | not planned | not planned | not planned |
| `directory::Directory` | not planned | not planned | not planned | not planned | not planned |
| `aggregate::Node` | not planned | not planned | not planned | not planned | not planned |
| `broadcast::Room` | not planned | not planned | not planned | not planned | not planned |
| `broadcast::EdgeActor` | not planned | not planned | not planned | not planned | not planned |
| `broadcast::RelayActor` | not planned | not planned | not planned | not planned | not planned |
| `broadcast::pusher::handler` | not planned | not planned | not planned | not planned | not planned |
| `db::handle` | not planned | not planned | not planned | not planned | not planned |
| `db::migrate` | not planned | not planned | not planned | not planned | not planned |
| `kv::Shard` | not planned | not planned | not planned | not planned | not planned |
| `queue::handler::handle` | not planned | not planned | not planned | not planned | not planned |

### Names that differ

Every other name on this page is the same word in every SDK, and CI holds it to that.

| Rust | In | Why |
| --- | --- | --- |
| `Actor::on_websocket_open` | Go | a field of `wasmkeep.Actor`, whose only connections are WebSockets |
| `Actor::on_websocket_open` | C | `ws` for WebSocket, as short as C names are |
| `Actor::on_websocket_open` | Zig | `ws` for WebSocket, as in the C SDK it is made of |
| `Actor::on_websocket_message` | Go | a field of `wasmkeep.Actor`, whose only connections are WebSockets |
| `Actor::on_websocket_message` | C | `ws` for WebSocket, as short as C names are |
| `Actor::on_websocket_message` | Zig | `ws` for WebSocket, as in the C SDK it is made of |
| `Actor::on_websocket_close` | Go | a field of `wasmkeep.Actor`, whose only connections are WebSockets |
| `Actor::on_websocket_close` | C | `ws` for WebSocket, as short as C names are |
| `Actor::on_websocket_close` | Zig | `ws` for WebSocket, as in the C SDK it is made of |
| `export_front!` | TypeScript | the module's default export is a front, made by `defineFront` |
| `export_front!` | Go | a function that is called, as `Serve` is: Go has no macros |
| `export_front!` | C | the hook itself: a front defines it alone, and is built with -DWK_FRONT |
| `export_front!` | Zig | a function that is called, as `wk.actor` is: Zig has no macros |
| `export_front!` | Python | a class, as `Actor` is, whose `exports` the module exports |
| `test_kit::Request::send_until_answered` | TypeScript | as `fetch`, which it repeats: JavaScript has no request to send |
| `test_kit::TestApp::start` | Python | the class itself: `with TestApp(...) as app` |
| `db::Client::migrations` | TypeScript | an option of the constructor: `new db.Client(address, { migrations })` |
| `db::Client::migrations` | Python | an option of the constructor: `db.Client(address, migrations=[...])` |
| `db::Client::migrations` | C | fields of the client: `.migrations` and `.migration_count` |
| `env::get` | Go | one flat namespace, where `get` alone says nothing: the call is the variable |
| `env::get` | C | one flat namespace, where `get` alone says nothing: the call is the variable |
| `env::get` | Zig | one flat namespace, where `get` alone says nothing: the call is the variable |

### What an SDK does not have

Each row above that says so, and the shared test vectors that an SDK does not read, from `sdks/gaps.txt`.

| | What |
| --- | --- |
| not planned | the client that a page has for a big room is TypeScript alone, as a page is; its rules are in vectors for another one |
| not planned | a map is checked and repaired by its operator, a component of the release, in Rust; the SDKs call it |
| not planned | TypeScript keeps its own replay workflows. Its client can call workflow.wasm |
| not planned | the classes that serve a pattern are in Rust, and each release has those of a map, a counting tree, a big room and a database ready to deploy: the SDKs have their clients |
| not planned | the classes of a key-value store and a queue are in Rust, and each release has them ready to deploy (`kv.wasm`, `queue.wasm`) |
| if somebody asks | Python and Go: clients made from a contract, whose requests and answers have types |
| not planned | C and Zig: clients made from a contract. Read an answer with a JSON library in C, and with `std.json` into a struct of your own in Zig |
| not planned | Python, Go, C and Zig use named steps. They do not offer replay workflows |

## Outgoing HTTP

`fetch` and each batch entry give a response or an error. A status such
as 500 is a response. The error keeps its text and adds two fields.

| SDK | Failure | Cut response |
| --- | --- | --- |
| Rust | `http::FetchError { kind, sent, message }` with `http::FetchKind` and `http::Sent` | `r.truncated` |
| TypeScript | `http.FetchError` with `kind`, `sent` and `message` | `r.truncated` |
| Python | `http.FetchError` with `kind`, `sent` and `str(e)` | `r.truncated` |
| Go | `error` holding `*wasmkeep.FetchError` with `Kind`, `Sent` and `Message` | `r.Truncated` |
| C | `wk_http_response` with `kind`, `sent` and `error` when `!ok` | `r.truncated` |
| Zig | On `error.Fetch`, read `wk.lastFetchError().?` and `wk.lastError()`. In a batch use `r.failure().?` and `r.err()`. Details have `kind` and `sent`. | `r.truncated()` |

`sent` is `no` only when no byte of this request left the host. Otherwise
it is `maybe`. Rust uses `Sent::No` and `Sent::Maybe`. A timeout can give
either. [Retry an uncertain write](../build/apis-outside.md#when-the-outcome-is-unknown)
only with the same key and a provider that honours it.

| Kind | Rust | Meaning |
| --- | --- | --- |
| `not-allowed` | `NotAllowed` | Host rules refused the address or port. |
| `unavailable` | `Unavailable` | Lookup, connection or TLS failed, or the host had no slot. |
| `timeout` | `Timeout` | A deadline passed. |
| `unknown-outcome` | `UnknownOutcome` | Broken connection, incomplete reply or other uncertain failure. |
| `invalid-request` | `InvalidRequest` | The request could not be built. |
| `too-large` | `TooLarge` | A size limit or length check failed. |

A response body cut at the requested limit still succeeds. At the limit
the SDK checks for an immediate end without waiting for more data.
`truncated` is true if the end was not confirmed. An exact fit with a
delayed end marker can therefore be flagged. A break before the limit
is an error.

The [shared cases](../../crates/wasmkeep-sdk/src/fetch-vectors.txt) give
the WASI code, kind and sent value for a failed response future on
WasmKeep. Local validation and synchronous rejection happen before any
send. Body and trailer failures are always uncertain. For privacy, a
name with only blocked addresses looks like a failed lookup.

### Stream an answer

Call `open` with the same request options as `fetch`. Check the status
and headers first. Choose raw bytes or server-sent events once. Each call
waits up to 200 ms and takes at most 64 KiB of input. An empty batch means
idle. Only the end marker means the body ended cleanly. Use `fetch` for a
whole answer.

| SDK | Open | One batch | End and cleanup | Failure |
| --- | --- | --- | --- | --- |
| Rust | `http::open(method, url, headers, body, timeout, limit)` | `answer.read()?`, `answer.events()?` | `None`, drop or `close()` | `http::StreamError.bytes_read` |
| TypeScript | Import `* as http` from `@wasmkeep/sdk/http-stream`. Call `http.open(url, options)` | `read()`, `eventBatch()` | `undefined`, `close()` | `StreamError.bytesRead` |
| Python | `from wasmkeep import http_stream as http`, then `http.open(url, ...)` | `read()`, `event_batch()` | `None`, `with` or `close()` | `StreamError.bytes_read` |
| Go | `wasmkeep.Open(url, opts)` | `Read()`, `Events()` | `io.EOF`, defer `Close()` | `*wasmkeep.StreamError` with `BytesRead` |
| C | `wk_http_open(&request, &s)` gives `s.head` | `wk_http_read(&s)`, `wk_http_events(&s)` | `s.done`, `wk_http_close`, always `wk_http_stream_free` | false and `s.bytes_read` |
| Zig | `wk.open(url, options)` | `read()`, `events()` then `batch.next()` | null, `close()`, defer `deinit()` | `error.Fetch`, `wk.lastStreamError().?.bytes_read` |

TypeScript and Python also have synchronous `events()` iterators. C and
Zig borrow the current batch until the next read or free. The host closes
all remaining readers at event end. The 30 s wall and CPU budget still
apply. Deploy readers only once all nodes link `http-stream`.

The host reads UTF-8, skips an initial BOM and comments, and joins data
lines with a newline. A blank line dispatches a block with data. The
default event name is `message`. The last valid `id` (initially empty)
and decimal `retry` in milliseconds (optional u32) carry forward.
There is no reconnect. EOF discards a block without its blank line.
A batch stops at 256 events or about 64 KiB of output.

The request body and the response body each have a 16 MiB cap. A positive
`limit` can lower the response cap. A block can take 64 KiB including
line endings and the blank line. CRLF counts as one byte for this check.
A larger block or body fails with `too-large`. An exact fit can reach EOF.
A failed read closes the stream and drops that batch. Check `kind` and
`sent` as for fetch. The count includes consumed body bytes in that
batch, up to the total limit. A read failure always gives `maybe`.
Switching modes gives `invalid-request`.

## Also available

The `actor` world includes the standard `wasi:http/proxy` world: outbound HTTP (`wasi:http/outgoing-handler`), clocks, randomness and stdio (what an actor writes to stdout and stderr goes to the node's log, line by line, within `--guest-log-rate`), and the `wasi:io` streams `blobs` reads and writes files through. The `wasi:cli` interfaces most standard libraries import are present but empty: no arguments, environment or terminal. `wasi:filesystem` and `wasi:sockets`, which many toolchains import whether or not the code uses them, are linked but reach nothing: no directory is opened to the guest, and every socket and name lookup is refused. A component importing an interface the host does not provide is refused at deploy time.
