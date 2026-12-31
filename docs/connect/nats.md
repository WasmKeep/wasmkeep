# NATS

Publish messages and ask services over your own NATS, from actors and the
front, through a named [connection](connections.md). You need NATS 2.2 or later.

**There is no subscribe.** A message cannot wake an actor. To react to
messages, run your own consumer outside WasmKeep, and let it call the app over
HTTP.

Working app: [`examples/nats`](../../examples/nats) in Rust.

## Set it up

```toml
[connections.events]
kind = "nats"
classes = ["orders", "_front"]  # who may use it; "_front" is the front
pool = 5                        # connections per node
```

Put the URL in a private file named `url`, then save it as a secret:

```text
tls://shop:PASSWORD@nats.example.com:4222
```

```bash
wasmkeep secrets set --bucket s3://my-bucket/prod --app acme/shop \
  --key secrets.key --connection events < url
```

[Set up a connection](connections.md#set-up-a-connection) has every step, with
`wasmkeep dev` and private networks.

| Part of the URL | Meaning |
| --- | --- |
| `tls://` or `nats://` | With TLS, or without. Without TLS works only inside an `--allow-connection` range, because the password travels as it is |
| `user:password@` or `token@` | Optional |
| Hosts | One to eight servers of one cluster, separated by commas. The port is 4222 if you leave it out |

Nothing else is accepted: no path, no `?`. Not supported: NKey, JWT, credentials
files, and servers that start TLS first (`handshake_first`).

## Call it

| Call | What it does |
| --- | --- |
| `publish` | Sends a message. Returns when the server has it. This does not say that a JetStream stream kept it |
| `publish_to_stream` | Sends a message to a JetStream stream. Returns the stream's name, the sequence number, and `duplicate` |
| `request` | Sends a message and returns the first reply |

TypeScript:

```ts
import * as nats from "@wasmkeep/sdk/nats";

nats.publish("events", "orders.created", JSON.stringify({ id: 42 }));
const ack = nats.publishToStream("events", "orders.created", JSON.stringify({ id: 42 }), {
  headers: { "Nats-Msg-Id": key },
});
const reply = nats.request("events", "pricing.quote", "sku-1");
```

Rust:

```rust
use wasmkeep_sdk::nats;

nats::publish("events", "orders.created", br#"{"id":42}"#)?;
let ack = nats::publish_to_stream(
    "events",
    "orders.created",
    &[nats::header("Nats-Msg-Id", &key)],
    br#"{"id":42}"#,
)?;
let reply = nats::request("events", "pricing.quote", b"sku-1")?;
```

<details>
<summary>Python, Go, C and Zig</summary>

```python
from wasmkeep import nats

nats.publish("events", "orders.created", b'{"id":42}')
ack = nats.publish_to_stream("events", "orders.created", b'{"id":42}', headers={"Nats-Msg-Id": key})
price = nats.request("events", "pricing.quote", "sku-1").text()
```

```go
// import "github.com/wasmkeep/wasmkeep/sdks/go/nats"
err := nats.Publish("events", "orders.created", body)
ack, err := nats.PublishToStream("events", "orders.created", body, nats.Header{"Nats-Msg-Id", key})
reply, err := nats.Request("events", "pricing.quote", []byte("sku-1"))
```

C and Zig need the C SDK's `wasmkeep_connect.c` in the build.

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

</details>

These get `not-allowed`, and nothing is sent:

| Refused | Why |
| --- | --- |
| A subject with `*` or `>`, a space, or an empty part such as `a..b` | A message goes to one subject |
| A subject that starts with `$SYS.`, `$JS.` or `$JSC.` | They belong to the server. Create streams with the `nats` tool |
| A subject that starts with `_INBOX.` | The node's replies come there |
| A header name with a space, a `:` or a character outside ASCII, or a value with a line break | They would break the message |

JetStream headers are allowed, such as `Nats-Expected-Stream`,
`Nats-Expected-Last-Sequence` and `Nats-TTL`.

## Make a write safe to repeat

[An event can run again](connections.md#make-every-write-safe-to-repeat).

**To a stream:** send a `Nats-Msg-Id` header with a key from the caller's
request. The stream keeps one message for each key, and answers `duplicate` for
the next ones.

- Make the stream's `duplicate_window` longer than any retry. It is two minutes
  by default.
- The stream compares only the key, not the subject or the message. To confirm
  a retry, save both with the key and compare them. Without that, answer `409`
  for a duplicate, as `examples/nats` does.

**Without a stream**, NATS keeps nothing and finds no duplicates. The
subscriber must handle a second copy itself.

## What an error means

The [common errors](connections.md#what-an-error-means) apply. NATS adds:

| Error | What happened | Call again? |
| --- | --- | --- |
| `server` | The NATS user may not publish to this subject. Nothing was published | After you fix the rights |
| `jetstream` | The stream refused the message and did not keep it. You get its status, its code and a text, such as `10071` and `wrong last sequence` | After you fix the cause |
| `no-responders` | No subscriber or no stream listens to this subject | Yes, but read below |

**`no-responders` is not always certain.** A service can send the same empty
`503` after it did the work. If one of your services does this, treat
`no-responders` as `unknown-outcome` and use a key. The SDKs mark it as safe to
retry.

A `request` that gets a reply with an error status answers `unknown-outcome`.

## Several servers

List the servers of one cluster in the URL. A new connection goes to the first
one that opens, in the order of the URL. The node does not use other servers
that NATS announces, so list each one that it may use.

## The NATS user

Give each connection its own user. It must be able to:

- publish to the app's subjects, and no others;
- subscribe to `_INBOX.>`, for the replies.

Your code sees replies as the server sends them. Connect only to servers that
you trust.

## Limits

| Limit | Value |
| --- | --- |
| A message with its headers | The server's `max_payload`, 1 MiB by default, and at most 4 MiB |
| Headers in a message | 1,024 |
| A subject | 1,024 bytes |
| Headers in a reply | 10,000, or a lower `max-rows` |
| Bytes in a reply | 8 MiB, or a lower `max-bytes` |
| Time of a call | 2 s by default, or the timeout in the call's options. Never past the event's end |

Set the server's `max_connections` above
[nodes x `pool`](connections.md#pools). Waiting and the circuit breaker are in
[How connections work](connections.md#pools).
