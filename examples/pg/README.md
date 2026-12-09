# Orders in PostgreSQL

An actor per customer (`orders/<customer>`) that keeps its orders in a
PostgreSQL database, through the app's connection binding `main`
([guide](../../docs/connect-postgres.md),
[ADR 0032](../../docs/adr/0032-external-databases-and-brokers.md)). The
node holds the database's URL and password; the actor only names the
binding, with [`wasmkeep_sdk::pg`](../../crates/wasmkeep-sdk/README.md#postgresql).

The routes are listed at the top of [`src/lib.rs`](src/lib.rs). The point
of the example is the write: `POST /orders` takes the order's key from the
client's `Idempotency-Key` header, and writes the order and the customer's
count in one statement that does nothing the second time. A client that
resends after a lost answer, an event run again on another node, or the
actor's own retry after `timeout` or `unknown-outcome` all land the order
once. The same app in TypeScript is [`examples/ts-pg`](../ts-pg), with the
same routes and answers.

## Run it

You need a PostgreSQL on this machine (`wasmkeep dev` opens the loopback
to connections; any other private address needs `--allow-connection` on a
node). From this directory:

```bash
# The URL is read by the node only: keep this file out of version control.
echo 'main=postgres://orders:secret@127.0.0.1:5432/orders?sslmode=disable' > .connections.local
chmod 600 .connections.local
cargo run --manifest-path ../../Cargo.toml -p wasmkeep-cli -- dev
```

In another terminal:

```bash
curl -X POST localhost:8080/actor/orders/alice/setup                    # ready
curl -H 'Idempotency-Key: 7f3a' -d 'tea' localhost:8080/actor/orders/alice/orders   # 201 placed 7f3a
curl -H 'Idempotency-Key: 7f3a' -d 'tea' localhost:8080/actor/orders/alice/orders   # 200 already placed 7f3a
curl -H 'Idempotency-Key: 7f3a' -d 'cake' localhost:8080/actor/orders/alice/orders  # 409: the key is taken
curl localhost:8080/actor/orders/alice/orders                           # 7f3a tea, total 1
```

A `503` with `Retry-After` means the call was not made (`unavailable`) or
its outcome is unknown: resend the same request, with the same key.

The class is `access = "open"` to keep the example short: anyone can
place an order for any customer. A real app puts a front, or an access
rule, in front of it.

`crates/wasmkeep-server/tests/connect_examples.rs` runs this example and
the TypeScript one against a real PostgreSQL (`WASMKEEP_TEST_POSTGRES_URL`).
