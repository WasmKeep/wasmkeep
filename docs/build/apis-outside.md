# Calling outside APIs

Pay, send mail or ask a model without doing it twice, even when a server dies or
a reply is lost. The code is from the [shop example](../../examples/shop), in
Rust. The same pattern works in every supported language.

1. Save the order, its idempotency key and an [alarm](concepts.md#alarms)
   together. Answer `202 pending`.
2. The alarm calls the provider with the saved key.
3. If the reply is lost, the alarm sends **the same key and the same order**
   again. A provider that honours the key returns the first receipt, without
   charging again.

For several steps in a row, such as reserve, pay and notify, use a
[workflow](workflows.md). It gives each step its own key.

## Save the order

Give each order an ID, and send every attempt to the same actor. In the shop,
`POST /actor/shop/order-7/pay` uses the key `shop-pay-order-7`. The row also
keeps the exact bytes to send and a deadline.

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

`save` puts the row and the alarm in one durable transaction:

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

The customer reads `GET /actor/shop/order-7/result`, or repeats the request and
gets the current result. The same name with another body gets `409`.

**The example accepts orders from anyone.** In your app, authenticate the
caller, check the price yourself, and make the IDs belong to the customer. Keep
the provider's credentials in [class secrets](../reference/project-file.md). Do
not change the provider's account or URL while orders are pending: a key counts
only where it was first used.

## Call the provider from the alarm

```rust
    let url = format!("{}{path}", env::get("PROVIDER_URL").unwrap_or_default());
    let headers = [("idempotency-key", key.as_str())];
    let reply = http::fetch("POST", &url, &headers, body, Duration::ZERO, MAX_REPLY);
```

What the shop does next. Check your provider's rules before you copy this.

| What the alarm sees | What to do |
| --- | --- |
| `200` with a complete answer | Save it durably and clear the alarm |
| `429` or a server error | Try again later. Respect `Retry-After` |
| Another `4xx` | Record a refusal |
| `invalid-request`, `not-allowed` | Stop. Check the request or the [outbound rules](../reference/security.md) |
| A failure with `sent = no` | Try again |
| A failure with `sent = maybe` | Try again **only with the saved key** |
| Anything else, or no time left | Stop, and check with the provider |

The shop waits 1, 2, 4 seconds and so on, up to 5 minutes, and stops after an
hour. Stop well before the provider forgets the key.

**Time.** The SDK's default timeout is 10 seconds for each wait: to connect, for
the first byte, and between two reads. The node allows 60 seconds at most. The
whole event has 30 seconds, waits and final save included. Other events of this
actor wait meanwhile.

## When the outcome is unknown

`sent` in [the error](../reference/api.md#outgoing-http) is about **one
attempt**.

- `no`: no byte left the node. You can repeat this attempt without a key.
- `maybe`: the provider may have acted, even if you saw no reply.

A later `no` does not settle an earlier `maybe`. If the node dies, you see no
error at all: treat that attempt as `maybe`.

- If the provider honours the key, use it again while it is valid.
- If it has a lookup, check the order there. A request can still be on its way.
- If it has neither, **stop automatic retries**. Compare with the provider's
  records before you charge again or ship. A new key can mean a second charge.

## Send a receipt

Use a separate job with its own key, and an HTTP mail API: the node [blocks SMTP
ports](../reference/security.md) by default. `accepted` means that the provider
took the message, not that it arrived. If the provider does not deduplicate, a
retry can send two receipts. For many mails, use a [push
queue](kv-and-queues.md#queues). Its deliveries can repeat too.

## Receive a webhook

Check the signature with
[`webhook.verify`](../reference/api.md#interface-webhook) on the raw body,
before you parse it. Every supported SDK has it, in actors and fronts.

```rust
    let headers = http::request_headers(request);
    let secret = env::get("HOOK_SECRET").unwrap_or_default();
    let format = webhook::Format::Hex("x-signature".into());
    if webhook::verify(body, &headers, &[secret], &format, None).is_err() {
        return Ok((401, Vec::new()));
    }
```

Answer `401` without the reason. The reason is for your log. Keep secrets and
signatures out of the log.

**A valid signature can be sent again by somebody else.** The `hex` format has
no time limit, so it can be sent again forever. Save each delivery's ID, from
the verified body, for as long as the sender may repeat it, and answer `200` to a
repeat:

```rust
    storage::exec_durable(
        "INSERT INTO inbox (id, body) VALUES (?1, ?2) ON CONFLICT (id) DO NOTHING",
        &params![id, body],
    )?;
    Ok((200, b"received".to_vec()))
```

Send every delivery to the same actor. For slow work, save an alarm with the
row. Webhooks can arrive out of order: ask the provider for the current state
before you act on an old one.

All the formats use HMAC-SHA256:

| Format | Headers | What is signed | You get |
| --- | --- | --- | --- |
| `hex` | One you name, with `sha256=` and 64 hex digits | The raw body | Nothing |
| `timestamped` | One you name, with `t=<seconds>,v1=<hex>`. More `v1` can follow | `t`, a dot, the raw body | The time |
| `standard` | `webhook-id`, `webhook-timestamp`, `webhook-signature` with `v1,<base64>` entries | ID, dot, timestamp, dot, raw body | The ID and the time |

- To change a secret, pass the old and the new one. One to eight are allowed.
- For `standard`, the secret is base64, with or without `whsec_`.
- Signed times may differ from the node's clock by 300 seconds, unless you set
  it.
- At most 16 signatures are read. A required header that comes twice is refused.

## Ask a model

The [agent example](../../examples/agent) asks a model from an alarm, and sends
the words as they come to a [big room](hot-actors.md#many-people-in-one-room),
so that every open tab can read along. The saved text is at
`GET /actor/answer/<id>/result` once the room says `done`.

- Give each question a new actor name. Another question to the same actor gets
  `409`.
- Read the reply with [`http.open`](../reference/api.md#stream-an-answer), as
  server-sent events. Save the text only once you saw the provider's end marker.
- The event still ends after 30 seconds, waiting included, with 50 ms of CPU.
  Choose a model and an answer size that fit.
- If the node dies, the next attempt asks again. It costs again and gives
  another text. Save an attempt number, clear the old text when a higher one
  arrives, and ignore lower ones.

For a short reply, use `fetch` and check `truncated` before you parse. The
default limit is 16 MiB.

## Test it

The [test kit](testing.md#test-every-death) kills the node before and after each
save. The [shop's provider for tests](../../examples/shop/tests/provider.rs)
records the charge and closes the connection without an answer. Together they
check that there is one charge, with the same key and bytes each time.
