# A shop that calls outside APIs

The [guide](../../docs/build/apis-outside.md) follows a payment from the order
to the receipt. The [tests](tests/provider.rs) play the provider on a
local port. They need no account. They set `PROVIDER_URL` and a test
`HOOK_SECRET` and allow loopback for the test node.

Run from this directory with the Rust target `wasm32-wasip2` and
the `wasmkeep` command of this checkout. With the dependencies cached:

```sh
cargo build --offline --locked -p wasmkeep-cli --manifest-path ../../Cargo.toml
CARGO_NET_OFFLINE=true WASMKEEP_BIN="$PWD/../../target/debug/wasmkeep" cargo test --offline --locked
```

| Request | Body | What to read next |
| --- | --- | --- |
| `POST /actor/shop/order-7/pay` | Order and price | `GET /actor/shop/order-7/result` |
| `POST /actor/shop/receipt-7/mail` | Receipt and customer ID | `GET /actor/shop/receipt-7/result` |
| `POST /actor/shop/q1/ask` | Question | `GET /actor/shop/q1/result` |
| `POST /actor/shop/inbox/webhook` | Signed JSON with an `id` | `GET /actor/shop/inbox/count` |

Use one name per job. A new job answers `202`. Repeat it with the same
body and name to read its state. Only the alarm calls the provider.
The inbox verifies the raw body and answers `200` after saving the event.

This is an open test app. It has no customer authentication or price
checks. Keep it away from real accounts.
