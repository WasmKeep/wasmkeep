# Order events in NATS

An actor per customer (`orders/<customer>`) that publishes its orders to a
NATS JetStream stream, and asks a pricing service for quotes, through the
app's connection binding `events`
([guide](../../docs/connect/nats.md),
[ADR 0032](../../docs/adr/0032-external-databases-and-brokers.md)). The
node holds the server's URL and credentials; the actor only names the
binding, with [`wasmkeep_sdk::nats`](../../crates/wasmkeep-sdk/src/nats.rs).

The routes are listed at the top of [`src/lib.rs`](src/lib.rs). The point
of the example is the publish: `POST /orders` takes the order's key from
the client's `Idempotency-Key` header and sends it as `Nats-Msg-Id`, and
the stream keeps the message once within its duplicate window. A client
that resends after a lost answer, an event run again on another node, or
the actor's own retry after `timeout` or `unknown-outcome` all publish it
once within that window. JetStream checks the ID alone across the stream.
The actor cannot verify the customer or item from a duplicate acknowledgement,
so it answers `409` even for a genuine retry. Check the original order before
sending anything else. A fresh key can publish the order twice.

## Run it

You need a NATS server with JetStream on this machine (`wasmkeep dev`
opens the loopback to connections; any other private address needs
`--allow-connection` on a node), and the stream:

```bash
nats-server -js &
nats stream add ORDERS --subjects 'orders.>' --dupe-window 2m --defaults
# A pricing service, for /quote:
nats reply pricing.quote 'price: 4.20'
```

From this directory, in another terminal:

```bash
# The URL is read by the node only: keep this file out of version control.
echo 'events=nats://127.0.0.1:4222' > .connections.local
chmod 600 .connections.local
cargo run --manifest-path ../../Cargo.toml -p wasmkeep-cli -- dev
```

Then:

```bash
curl -X POST -H 'Idempotency-Key: 7f3a' -d 'tea' localhost:8080/actor/orders/ada/orders   # 201 stream ORDERS seq 1
curl -X POST -H 'Idempotency-Key: 7f3a' -d 'tea' localhost:8080/actor/orders/ada/orders   # 409 check the original order
curl 'localhost:8080/actor/orders/ada/quote?item=tea'                                     # price: 4.20
```

A `503` with `Retry-After` means nothing was published (`unavailable`)
or the outcome is unknown: resend the same request, with the same key.
Without the stream the publish answers `503 no responders (bare 503)`.
Retry that status only if your services never send a bare 503 themselves.

The class is `access = "open"` to keep the example short: anyone can
publish an order for any customer. A real app puts a front, or an access
rule, in front of it.
