# An order with named steps

The [engine](../patterns/workflow) calls the [handler](src/lib.rs)
once per alarm. The [project](wasmkeep.toml) reuses the
[order client](../workflows/app). See [named steps](../../docs/build/named-steps.md)
for the protocol and limits.

A handler can run twice. The payment provider must remember the first
charge and reply for each `Idempotency-Key`. The handler stores the
receipt and its reply in one local transaction.

## Run the tests

From this directory, with the Rust `wasm32-wasip2` target and cached
dependencies, build the CLI and run the [node tests](tests/deaths.rs).
They need local ports. The test kit builds all three components.
The test provider runs on loopback and drops the first payment reply.

```sh
cargo build --offline --locked -p wasmkeep-cli --manifest-path ../../Cargo.toml
CARGO_NET_OFFLINE=true WASMKEEP_BIN="$PWD/../../target/debug/wasmkeep" cargo nextest run --offline --locked --test deaths
```

## Try an order

Use a test provider only. The example app accepts outside requests
without authentication. Set `PROVIDER_URL` in `.env.local` to a test
endpoint allowed by your node. It receives the order bytes by POST.
It should return 200 with a short receipt. The test kit sets this
value itself.

| Request | What it does |
| --- | --- |
| `POST /actor/app/main/orders/one` | Start with the order bytes. The example records a reservation and sleeps for 100 ms. |
| `POST /actor/app/main/orders/one/approve` | Approve the charge. The wait lasts one minute. |
| `GET /actor/app/main/orders/one` | Read status. A successful run returns `shipped` and the receipt. |
| `POST /actor/app/main/orders/one/cancel` | Cancel the remaining work. |

The reservation and shipping steps only produce example results.
The charge step calls the provider.
