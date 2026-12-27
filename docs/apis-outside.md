# Calling outside APIs

Let an alarm make the payment. Save the order, its idempotency key and
the alarm together. Once that save succeeds, answer `202 pending`. The
customer can close the page. The alarm will call the provider.

Suppose the provider charges the card and the connection breaks. The
order still says `pending`. On the next attempt the alarm sends **the same
key and the same order**. A provider that remembers the charge under that
key can return its receipt without charging again.

The [shop](../examples/shop) does this with Rust and `http::fetch`.
**The app supplies the key, interprets the reply and sets the
next alarm.** It asks the host to verify incoming webhooks.
The [alarm](concepts.md#alarms) pattern works in Rust, TypeScript,
Python, Go, C and Zig. For a sequence such as reserve, pay and notify,
a [workflow](workflows.md) can keep the result of each step. Send the key
from Rust's `wf.step_keyed` or the key passed to a
[TypeScript](workflows.md#typescript) `wf.step` callback. A step can run
again before its result is saved.

## Save the order

Give each order an ID before the first request. Send every attempt to
the same actor. In the shop, `POST /actor/shop/order-7/pay` gives the
payment the key `shop-pay-order-7`. Its body holds the order and amount.
A repeat gets the current result. A different body or operation at that
name gets `409`.

The [actor](../examples/shop/src/lib.rs) gives each job its own alarm.
It keeps the exact bytes to send, the operation, the key and a deadline.
A new row starts at `202` with a one-second retry pause.

```rust
    let key = format!("shop-{}-{name}", path.trim_start_matches('/'));
    let now = now_ms();
    let deadline = i64::try_from(now + HOUR).unwrap_or(i64::MAX);
    save(
        "INSERT INTO job (id, path, key, body, deadline) VALUES (1, ?1, ?2, ?3, ?4)",
        &params![path, key, body, deadline],
        Some(now),
    )?;
```

In `save`, the alarm change joins the SQL transaction. The same helper
moves the alarm on a retry and clears it when the result is saved.

```rust
fn save(sql: &str, args: &[Value], alarm: Option<u64>) -> Result<(), SqlError> {
    storage::exec("BEGIN", &[])?;
    let result = (|| {
        storage::exec(sql, args)?;
        match alarm {
            Some(at) => alarms::set_alarm(at),
            None => alarms::clear_alarm(),
        }
        storage::exec_durable("COMMIT", &[])?;
        Ok(())
    })();
    if result.is_err() {
        // Cleanup only. A failed commit may already have landed.
        let _ = storage::exec("ROLLBACK", &[]);
    }
    result
}
```

If the client misses the reply, it can read `GET /actor/shop/order-7/result`
or repeat the original request. Keep the record as long as a client can
retry. See [what saved means](what-saved-means.md).

The example accepts test orders from anyone. In an app, authenticate
the caller, check the price yourself and scope IDs to the customer.
Keep the provider account and endpoint stable across retries. Keep
credentials in [class secrets](project-file.md), outside the order.

## Make one attempt per alarm

The alarm reads only a pending row. Its call uses the saved key.

```rust
    let url = format!("{}{path}", env::get("PROVIDER_URL").unwrap_or_default());
    let headers = [("idempotency-key", key.as_str())];
    let reply = http::fetch("POST", &url, &headers, body, Duration::ZERO, MAX_REPLY);
```

`Duration::ZERO` selects the [Rust SDK default](../crates/wasmkeep-sdk/src/http.rs)
of **10 seconds per wait**. It applies to connecting, waiting for the first
byte and each gap between reads. When a guest omits a timeout at the WASI
level, the [host](../crates/wasmkeep-server/src/egress.rs) uses **30 seconds**
for that wait. It caps each at 60 seconds.

The [actor event](../crates/wasmkeep-server/src/actor.rs) has 30 seconds
of wall time by default. That includes all the waits and the final save.
A larger HTTP timeout cannot extend it. Other events for this actor wait
while the call runs. Leave time to save the answer.

The test provider has a small contract. Check yours before using these rules.

| What the alarm sees | What the shop does |
| --- | --- |
| `200` with a complete answer within the limit | Save it durably and clear the alarm. |
| `429` or a server error such as `500` | Schedule another attempt. Respect `Retry-After`. |
| Another `4xx` | Record a refusal. This provider treats it as final. |
| `invalid-request` or `not-allowed` | Stop and check the request or the host rules. |
| A temporary failure with `sent = no` | Retry. This attempt needs no key. |
| A failure with `sent = maybe` | Retry only with the saved key. |
| Unexpected status, oversized answer or retry window exhausted | Stop and ask for a check with the provider. |

The shop sets the next alarm for 1, 2, 4 seconds and so on, up to
5 minutes. A longer `Retry-After` wins. It can give seconds or an HTTP
date. The shop saves the new pause and the alarm together. It starts no
attempt after an hour. Choose a window shorter than the provider's key
retention time. Allow for late alarms and time in flight.

The host also retries a failed or trapped alarm with growing pauses.
A node can die after a charge and before the save. Even a successful
call can then run again.

## When the outcome is unknown

Check [the fetch error](reference/api.md#outgoing-http) before retrying a
payment. Its `sent` field covers **one attempt**.

- `no` means no byte of this request left the host. You can repeat this
  attempt without a key. A refused address, a failed lookup or a TLS
  handshake timeout can give this result.
- `maybe` means the provider could have acted. A lost reply gives this
  result even if you saw no response bytes. A timeout can give either
  result. Check `sent`, even when you know the `kind`.

The shop sends the saved key every time. A later `no` cannot settle an
earlier `maybe`. If the node dies, there may be no error to inspect.
Treat that attempt as uncertain too. The actor's transaction covers
only its own database.

- If the provider honours the key, reuse it while it is valid.
- If it offers a lookup, check the order or receipt there. Allow for
  a request still in flight.
- If neither is available, stop automatic retries for that operation.
  Keep the order pending for review. Compare it with the provider's
  records before charging again or shipping. A new key can mean a second
  charge.

## Send a receipt

Use a separate job for mail. The shop posts the receipt to an HTTP mail
API with its own key. An answer of `accepted` means the provider took
the message. Delivery can still fail. Check whether the provider
deduplicates sends. Without that support, a retry can send two receipts.
The host blocks SMTP ports. A [push queue](kv-and-queues.md) can spread
the work across jobs. Its deliveries can repeat too.

## Receive a webhook

Use [`webhook.verify`](reference/api.md#interface-webhook) before parsing
the body. Actors and fronts in all six SDKs use the same host check.
Read the raw bytes once. Writing JSON back can change a space or the
last newline. Keep repeated headers. The host rejects a second copy of
a required header, even if its name differs only in case.

The [shop](../examples/shop/src/lib.rs) expects one `X-Signature` header.

```rust
    let headers = http::request_headers(request);
    let secret = env::get("HOOK_SECRET").unwrap_or_default();
    let format = webhook::Format::Hex("x-signature".into());
    if webhook::verify(body, &headers, &[secret], &format, None).is_err() {
        return Ok((401, Vec::new()));
    }
```

Choose the format the sender uses. All three use HMAC-SHA256.

| Format | Headers | Bytes to sign | Success |
| --- | --- | --- | --- |
| `hex` | Name the header with `sha256=` and 64 hex digits. | Raw body | No ID or time |
| `timestamped` | Name the header with `t=<seconds>,v1=<hex>`. More `v1` tags may follow. | The exact `t` value, a dot and the raw body | Unix seconds |
| `standard` | `webhook-id`, `webhook-timestamp` and `webhook-signature`. The last holds space-separated `v1,<base64>` entries. | ID, a dot, timestamp, a dot and the raw body | ID and Unix seconds |

For Standard Webhooks, pass a base64 secret with or without `whsec_`.
The host decodes it. The other formats use the secret's UTF-8 bytes.
During rotation pass both secrets. Supply one to eight nonempty secrets.
Any one may match. The host compares every candidate in constant time.
It accepts up to 16 signatures. Other schemes such as `v0` and `v1a`
count toward the limit and cannot match.

The body has the usual event limit. The host checks signed times against
its own clock. The default tolerance is 300 seconds either way. Zero
requires the same second. On failure, answer **401 without the reason**.
The reason is for the log. Keep secrets and tags out of logs.

**A valid signature can be replayed within the tolerance.** The hex
format has no time limit. The app must deduplicate by signed ID.
For the shop, parse the ID from the verified body. Route each delivery
to the same inbox. Keep one row per ID and answer `200` after the
durable write, including on a repeat.

```rust
    storage::exec_durable(
        "INSERT INTO inbox (id, body) VALUES (?1, ?2) ON CONFLICT (id) DO NOTHING",
        &params![id, body],
    )?;
    Ok((200, b"received".to_vec()))
```

The shop just counts rows. For slow work, save an alarm with the event
and handle it later. Keep IDs through the sender's replay window. Events
can arrive out of order. Check the current payment at the provider before
acting on a late notice.

## Ask a model

The [agent](../examples/agent) posts a question from an alarm. Its
[`answer` actor](../examples/agent/src/answer.rs) sends each group of
words to a [big room](designing-for-hot-actors.md). Join the room before
posting. Every tab can read along. Fetch the saved text from
`GET /actor/answer/<id>/result` when the room says `done`.

Give each question a new actor name. A second request to the same actor
waits behind its alarm. The actor saves its attempt number before it
calls the model. A dead actor cannot resume a provider's reply. The next
attempt can cost money and produce different text. Clear the old text
when a higher attempt arrives. Ignore lower attempts.

Use [`http.open`](reference/api.md#stream-an-answer) to see the status
and headers first. Ask for server-sent events. The host collects up to
200 ms of input at a time. It keeps partial lines, characters and events
between reads. Parse the provider's JSON in the guest. Check the provider's
end marker before saving the text. A closed socket alone proves little.

The event still ends after 30 s. Waiting counts toward that time.
Parsing and publishing share the default 50 ms of guest CPU. Choose a
model and an answer size that fit both limits. Close early to give the
connection back. The host closes any reader left open at event end.

For a whole reply use `fetch` and check `truncated` before parsing.
The SDK default is 16 MiB. The shop asks for 64 KiB and rejects a cut
answer.

## Test the gap between charge and save

The [provider in the tests](../examples/shop/tests/provider.rs) keeps a
ledger outside the node. It records the first charge and closes the
connection. The [test kit](build/testing.md#every-death) runs that case
with the node killed before and after each save in turn. Each run
checks the request bytes, the key, the saved result and one charge in
the ledger. The dropped connection tests a point between saves that
`every_death` alone cannot select.
