# NATS through a connection

An app reaches an external NATS server or cluster through a
**connection**: a binding the app declares by name, whose URL (servers,
user and password or token) is a secret only the node reads. Actors and
the front call `publish` and `request` on the binding; the node keeps a
pool of connections and checks where they may go. The design is
[ADR 0032](adr/0032-external-databases-and-brokers.md), and most of what
[PostgreSQL through a connection](connect-postgres.md) says holds here
too: this page says what differs.

There is no subscribe: a message cannot wake an actor. An app that must
react to messages runs a consumer of its own outside WasmKeep, which calls
the app over HTTP.

Example: [`examples/nats`](../examples/nats) (Rust).

## Declare the binding, set its URL

```toml
[connections.events]
kind = "nats"
classes = ["orders", "_front"]  # who may call it; "_front" is the front
pool = 5                        # connections per node (default 5)
max-rows = 10000                # optional: headers in a reply, at most the default
max-bytes = 8388608             # optional: bytes in a reply, at most the default (8 MiB)
```

For how `pool` adds up across nodes and what a call does when none is free, see [Connections: many actors, one database](connections.md).

The URL is a secret of the binding's name, as for PostgreSQL
(`wasmkeep secrets set ... --connection events < url`, `--connection
events=FILE` on a node, `events=nats://...` in the `[dev] connections`
file). Its grammar is closed:

- `nats://` (plain TCP) or `tls://` (TLS);
- an optional `user:password@` (both non-empty) or `token@` (a token
  alone); without either, `CONNECT` carries no credential;
- one to eight servers separated by commas, each a name or an IP literal
  (IPv6 in brackets) with an optional port (4222): the servers of one
  NATS cluster. A new connection goes to the first that opens, in the
  URL's order;
- nothing else: no path, no query, no fragment.

No NKey, JWT or credentials file in this version. Anything else is
refused when the secret is set, naming the binding and the reason, never
a part of the URL.

NATS 2.2 or later: the node needs message headers, which carry a
request's "no responders" status and JetStream's options.

## Call it

Rust ([`wasmkeep_sdk::nats`](../crates/wasmkeep-sdk/README.md#nats)):

```rust
use wasmkeep_sdk::nats;

// Core NATS: returns once the server has the message.
nats::publish("events", "orders.created", br#"{"id":42}"#)?;

// Into a JetStream stream: returns its acknowledgement.
let ack = nats::publish_to_stream(
    "events",
    "orders.created",
    &[nats::header("Nats-Msg-Id", &key)],
    br#"{"id":42}"#,
)?;

// A service's answer: the first reply.
let reply = nats::request("events", "pricing.quote", b"sku-1")?;
```

TypeScript (`@wasmkeep/sdk/nats`):

```ts
import * as nats from "@wasmkeep/sdk/nats";

nats.publish("events", "orders.created", JSON.stringify({ id: 42 }));
const ack = nats.publishToStream("events", "orders.created", JSON.stringify({ id: 42 }), {
  headers: { "Nats-Msg-Id": key },
});
const reply = nats.request("events", "pricing.quote", "sku-1");
```

Python (`wasmkeep.nats`), Go (the package `sdks/go/nats`), C and Zig (with the C
SDK's `wasmkeep_connect.c` in the build):

```python
from wasmkeep import nats

nats.publish("events", "orders.created", b'{"id":42}')
ack = nats.publish_to_stream("events", "orders.created", b'{"id":42}', headers={"Nats-Msg-Id": key})
price = nats.request("events", "pricing.quote", "sku-1").text()
```

```go
err := nats.Publish("events", "orders.created", body)
ack, err := nats.PublishToStream("events", "orders.created", body, nats.Header{"Nats-Msg-Id", key})
reply, err := nats.Request("events", "pricing.quote", []byte("sku-1"))
```

```c
wk_nats_options once = {.headers = &(wk_header){"Nats-Msg-Id", key}, .header_count = 1};
wk_nats_ack ack;
if (!wk_nats_publish_to_stream(&ack, "events", "orders.created", body, len, &once)) return wk_reply(503, "%s\n", wk_error());
wk_nats_ack_free(&ack);
```

```zig
var reply = try wk.nats.request("events", "pricing.quote", "sku-1", .{});
defer reply.deinit();
```

One contract test asks every SDK the same questions of a real `nats-server`, and
holds each answer against Rust's.

- **`publish`** sends the message and a `PING`, and returns at the
  server's `PONG`: the server has the message. That says nothing of a
  JetStream stream: the node does not ask the server whether a subject
  belongs to one.
- **`publish` with `jetstream`** (`publish_to_stream`, `publishToStream`)
  sends the message with a reply subject of the call's own and returns
  the stream's acknowledgement: its name, the message's sequence, and
  `duplicate` when the stream already held a message with the same
  `Nats-Msg-Id` within its duplicate window (and kept the earlier one).
  No stream for the subject is `no-responders`; a stream that refuses the
  message (`Nats-Expected-Last-Sequence` not met, say) is `jetstream`
  with its status code, JetStream's own code (`10071`) and the node's
  text for that code (`wrong last sequence`); a code the node does not
  know reads `the stream refused the message`.
- **`request`** sends the message with a reply subject the node owns and
  returns the first reply, its headers and body; later replies to the
  same request are never read. Nobody listening is `no-responders`; no
  reply within the timeout is `timeout`.

The timeout is 2 s unless the call asks for another, never past the
event's deadline. Headers are any number of `Name: value` pairs, a name
more than once if needed; a message's headers and body together are at
most the server's `max_payload` (from its `INFO`, 1 MiB by default) and
the connector's 4 MiB request cap.

### Refused before anything is sent

With `not-allowed`, before any byte leaves the node:

- a subject that is empty, longer than 1,024 bytes, holds whitespace or a
  control character, has an empty token (`a..b`), or holds a wildcard
  (`*`, `>`): a message is published to one subject;
- a subject of the server's own: `$SYS.` (the system account), `$JS.`
  (JetStream's API under any domain, its acknowledgements and flow
  control: a stream, a consumer or a key-value bucket is the operator's
  to create, with the `nats` tool), `$JSC.`;
- an `_INBOX.` subject: the node's replies come there;
- a header name that is empty or holds a space, a `:` or a character
  outside printable ASCII, or a value with a line break or a control
  character.

JetStream headers (`Nats-Msg-Id`, `Nats-Expected-Stream`,
`Nats-Expected-Last-Sequence`, `Nats-TTL`, ...) are allowed. What a
binding may publish to beyond that is the NATS user's permissions: give
it a user that may publish only to its subjects, and subscribe only to
`_INBOX.>` (the replies). A permissions refusal comes back as `server`
with a fixed text naming the subject the guest sent (`publishing to
"orders" is refused by the server's permissions`), and the connection
goes on.

## The failure model

Everything [the PostgreSQL page](connect-postgres.md#the-failure-model)
says about durability, at-least-once events and the absence of fencing
holds: **a message the app must not send twice needs a key.**

| Error | What it means | Send it again? |
| --- | --- | --- |
| `server` | The server refused the message (permissions); nothing was published | After fixing the cause |
| `no-responders` | A bare `503` usually means there is no subscriber or stream for the subject. | Only if your services never send a bare `503` themselves |
| `jetstream` | The stream refused the message and did not keep it | After fixing the cause |
| `not-allowed` | No such binding, another kind, the class is not listed, no URL, or a refused subject or header; nothing sent | No |
| `unavailable` | Nothing was sent: `pool busy`, `breaker open`, `node busy`, `not held`, the connect failed | Yes |
| `timeout` | The deadline passed after the message was sent: it may have been delivered, or kept by a stream | Only if keyed |
| `unknown-outcome` | The connection broke once a byte may have left; a stream's answer could not be read, carried a status or passed the caps; or a request's reply carried a status: it may have been delivered or kept | Only if keyed |
| `too-large` | The message passed a limit (not sent), or a request's reply passed the binding's caps (the request went) | A publish: no; a request: only if keyed |

**When a 503 is safe to retry.** The server sends `NATS/1.0 503` with no
description, no payload and at most a `Nats-Subject` header. A service
can send exactly that reply after acting on a request. The SDK retry
flag assumes your services never do this. If they can, treat
`no-responders` as an unknown outcome and use a key. A description,
another header or a payload makes a 503 an `unknown-outcome`.

JetStream may omit `duplicate` for a fresh publish. A present value
must be a boolean. A malformed acknowledgement gives `unknown-outcome`.
The node rejects an `INFO` message with malformed capability flags
or an invalid payload limit. Omitted fields still use their defaults.

**How to key a message.** For a stream, a `Nats-Msg-Id` header from the
caller's request (never from a counter in the actor's database), with
the stream's duplicate window (`duplicate_window`, two minutes by
default) longer than any retry: a resend within it is kept once, and the
acknowledgement says `duplicate`. The stream compares only the ID across
all its subjects. To confirm a retry, keep the subject and payload with
the key and check both. Without that record, [`examples/nats`](../examples/nats)
answers `409` on any duplicate, even a retry after a lost answer. Check
the original order before taking further action.

Core NATS keeps nothing and has no
duplicate check: a subscriber that must not act twice keys what it does
itself. `examples/nats` keys each order by the client's `Idempotency-Key`,
retries once inside the event after an unknown outcome, and answers a
`503` with `Retry-After` when the outcome stays unknown.

## Where a connection may go

As for PostgreSQL: public addresses, and the private ones
`--allow-connection RANGE[:PORT]` opens, checked on every address actually
connected to, for every server of the URL. The servers a NATS server
names in its `INFO` (`connect_urls`, the cluster's other servers) are
never connected to: a binding reaches the servers its URL lists, and
nothing else.

Plain TCP (`nats://`) is accepted only to an address inside an
`--allow-connection` range: `CONNECT` sends the password or token as it
is. `tls://` reads the server's `INFO` in the clear (as NATS does), then
starts TLS, verified against the server's host name, the built-in roots
and `--outbound-ca`, before anything else is sent: a server that offers
no TLS gets no credential. A server set to TLS first (`handshake_first`)
is not served in this version. NATS's port is not on the blocked list.

The URL and the credentials are in no log line, metric, trace or error.
A connect that fails reaches the guest as `unavailable("the connection
could not be opened")` whatever the cause; the cause (refused by policy,
TLS, `auth`) goes to the operator's log and to
`wasmkeep_connect_connects_total`. No text of the server's reaches the
guest in an error: a permissions refusal is a fixed text with the
subject the guest sent, and a stream's refusal carries its two codes and
the node's text for its `err_code`. A reply is the server's, though: a
server that has the binding's credentials could send them back in one,
so a binding's URL is only as secret as its server is trusted. The same
holds for a stream's acknowledgement: its `stream` name (with the
sequence and `duplicate`) is the server's, passed to the guest as sent.

## Pools

As for PostgreSQL ([pool sizing](connect-postgres.md#pool-sizing)): one
pool per node, app and binding, at most `pool` connections, closed after
60 s idle; a call waits at most 1 s for a connection. One connection runs
one call at a time. A deadline reached during checkout leaves the message
unsent (`unavailable`). If cleanup of a reply subscription stalls, the
node closes the session and returns the known answer. A call leaves
nothing running on the server, so a connection closed after a timeout
frees its slot at once. A connection
whose server announced lame duck mode is not handed out again. The
server's `max_connections` (or the account's) is the hard ceiling; size
it above nodes × `pool` per binding, or, with
[`pool-total`](connections.md#a-limit-for-the-whole-cluster-pool-total),
above the total plus one node's ceiling.

## When the server is down

The binding's circuit breaker works as
[PostgreSQL's](connect-postgres.md#when-the-server-is-down): after 5
failures in a row to reach the server (a failed connect, or a call sent
that heard nothing back for a second before it timed out) it answers
`unavailable("breaker open")` at once for 1 s, then lets one call through;
the pause doubles up to 5 s while that call fails, and any answer closes
it. A new connection to another server of the list than the last is counted in `wasmkeep_connect_failovers_total{change="server"}`. Errors the server answers, refusals by the node and
`unknown-outcome` never count.

## Watching it

The metrics are PostgreSQL's, with `kind="nats"` on
`wasmkeep_connect_calls_total` and `wasmkeep_connect_call_seconds`
(`server`, `no-responders` and `jetstream` count as `error`); a trace's
`connect` span carries the binding, the kind and the outcome, never a
subject, a header or a payload.
