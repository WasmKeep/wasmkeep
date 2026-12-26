# Test what a death leaves

A node can die at any moment: a machine fails, a process is killed. Your app is right if a
client that gets no answer can send the same again. The test kit runs your app on a real
node and kills it at a write, in your own test runner, without Docker and without a bucket.

It needs the `wasmkeep` command of the SDK's version, on `PATH` or named by `WASMKEEP_BIN`.
Your app is the [`wasmkeep.toml`](../project-file.md) that you have, in any language: the
test speaks HTTP to it.

```toml
[dev-dependencies]
wasmkeep-sdk = { version = "0.23", features = ["test-kit"] }
```

```rust
use wasmkeep_sdk::test_kit::{After, TestApp, every_death};

#[test]
fn an_order_sent_again_is_kept_once() {
    let app = TestApp::start("wasmkeep.toml");
    let order = || app.post("/orders").header("idempotency-key", "k1").body("tea").send();
    app.node_dies(After::Save("orders/main")); // at its next durable write, once
    assert!(order().is_err());                  // no answer: it may have happened
    assert_eq!(order().unwrap().status(), 200); // on a new node, with an empty disk
    assert_eq!(app.get("/orders").send().unwrap().text(), "tea\n");
}
```

In TypeScript, with Node's test runner or another:

```ts
import { TestApp, everyDeath } from "@wasmkeep/sdk/test-kit";

test("an order sent again is kept once", async () => {
  await using app = await TestApp.start("wasmkeep.toml");
  const order = () =>
    app.fetch("/orders", { method: "POST", headers: { "idempotency-key": "k1" }, body: "tea" });
  await app.nodeDies({ after: "save", actor: "orders/main" });
  await assert.rejects(order());
  assert.equal((await order()).status, 200);
  assert.equal(await (await app.fetch("/orders")).text(), "tea\n");
});
```

`Before::Save` (`before: "save"`) kills the node before the write is in the bucket: nothing is left of it.
`After::Save` (`after: "save"`) kills it once the write is there. The client gets no answer in either, and
cannot tell them apart. That is what your app has to bear.

## Every death

You need not know where a death hurts. `every_death` runs a test once and counts what the
app saved, then once more for each write and each of the two moments, with the app as it was
deployed:

```rust
every_death("wasmkeep.toml", |app| {
    let order = || app.post("/orders").header("idempotency-key", "k1").body("tea").send();
    while order().is_err() {} // as a client does
    assert_eq!(app.get("/orders").send().unwrap().text(), "tea\n");
});
```

```ts
await everyDeath("wasmkeep.toml", async (app) => {
  const order = () =>
    app.fetch("/orders", { method: "POST", headers: { "idempotency-key": "k1" }, body: "tea" });
  while (!(await order().catch(() => undefined))); // as a client does
  assert.equal(await (await app.fetch("/orders")).text(), "tea\n");
});
```

One that fails says where: `the node died after save 1 of 1 was in the bucket, one of
orders/main`. Allow some 3 s for each: an app that saves ten times in a test takes a minute.

[`examples/orders`](../../examples/orders) has both, and a third test that shows what the
key is for: without it, one of the deaths leaves two orders.

## What it does not promise

- **Not every order of things.** One death at a time, at a write. It proves nothing about
  what lies between two writes, such as a call to a payment service: the nearest moment is
  after the write before it.
- **The times are not those of production.** A client that tries again within seconds finds
  the actor about 1.3 s after a death here; in production that takes 15 s or more. An
  overdue alarm rings within half a second here, and within 10 s there.
- **No clock can be moved.** An alarm in an hour is not tested in a second.
- **What your app calls outside is the real thing,** or a fake of yours. For one on this
  machine: `TestApp::start_with(project, &["--allow-outbound", "127.0.0.1"])`, or
  `TestApp.start(project, { serve: ["--allow-outbound", "127.0.0.1"] })`.
- **A machine that stands still** for most of a second makes a node give up its actors, as a
  long pause does in production. The kit notices, runs that case again, and at last says
  `this machine stalled` rather than that your app is wrong.
