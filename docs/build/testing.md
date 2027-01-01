# Testing

Check that your app survives a crash. The test kit runs your app on a real node,
kills the node at the moment of a write, and starts another one. You write the
test in your own test runner. It needs no Docker and no bucket.

The idea is simple: a client that gets no answer sends the same request again,
and the order must be there once.

You need the `wasmkeep` command of the SDK's version, on `PATH` or in
`WASMKEEP_BIN`. Your app can be in any language: the test speaks HTTP to the app
of your [`wasmkeep.toml`](../reference/project-file.md).

## Write a test

These tests are for the app in [`examples/orders`](../../examples/orders).

**Rust:**

```toml
[dev-dependencies]
wasmkeep-sdk = { version = "0.31.1", features = ["test-kit"] }
```

```rust
use wasmkeep_sdk::test_kit::{After, TestApp, every_death};

#[test]
fn an_order_sent_again_is_kept_once() {
    let app = TestApp::start("wasmkeep.toml");
    let order = || app.post("/actor/orders/main").header("idempotency-key", "k1").body("tea").send();
    app.node_dies(After::Save("orders/main")); // at its next durable write, once
    assert!(order().is_err());                  // no answer: it may have happened
    assert_eq!(order().unwrap().status(), 200); // on a new node, with an empty disk
    assert_eq!(app.get("/actor/orders/main").send().unwrap().text(), "tea\n");
}
```

**TypeScript**, with any test runner, here Node's:

```ts
import assert from "node:assert/strict";
import { test } from "node:test";
import { TestApp, everyDeath } from "@wasmkeep/sdk/test-kit";

test("an order sent again is kept once", async () => {
  await using app = await TestApp.start("wasmkeep.toml");
  const order = () =>
    app.fetch("/actor/orders/main", { method: "POST", headers: { "idempotency-key": "k1" }, body: "tea" });
  await app.nodeDies({ after: "save", actor: "orders/main" });
  await assert.rejects(order());
  assert.equal((await order()).status, 200);
  assert.equal(await (await app.fetch("/actor/orders/main")).text(), "tea\n");
});
```

**Python**, with any test runner, here pytest:

```python
import pytest
from wasmkeep.test_kit import NoAnswer, TestApp

def test_an_order_sent_again_is_kept_once():
    with TestApp("wasmkeep.toml") as app:
        order = lambda: app.post("/actor/orders/main", "tea", {"idempotency-key": "k1"})
        app.node_dies(after="save", actor="orders/main")
        with pytest.raises(NoAnswer):
            order()
        assert order().status == 200
        assert app.get("/actor/orders/main").text() == "tea\n"
```

**Go**, with `go test`:

```go
package orders_test

import (
	"testing"

	"github.com/wasmkeep/wasmkeep/sdks/go/testkit"
)

func TestAnOrderSentAgainIsKeptOnce(t *testing.T) {
	app := testkit.Start(t, "wasmkeep.toml")
	order := testkit.Request{Method: "POST", Path: "/actor/orders/main", Body: "tea",
		Header: map[string]string{"idempotency-key": "k1"}}
	app.NodeDies(testkit.AfterSave, "orders/main")
	if _, err := app.Send(order); err == nil {
		t.Fatal("an answer")
	}
	app.SendUntilAnswered(order)
	if all := app.SendUntilAnswered(testkit.Request{Path: "/actor/orders/main"}).Text(); all != "tea\n" {
		t.Fatal(all)
	}
}
```

**Zig**, with
`zig test --dep test_kit -Mroot=orders.zig -Mtest_kit=PATH/test_kit.zig`:

```zig
const std = @import("std");
const kit = @import("test_kit");
const key = [_]std.http.Header{.{ .name = "idempotency-key", .value = "k1" }};

test "an order sent again is kept once" {
    try kit.withApp("wasmkeep.toml", .{}, {}, struct {
        fn run(_: void, app: *kit.App) !void {
            const order: kit.Request = .{ .method = .POST, .path = "/actor/orders/main", .headers = &key, .body = "tea" };
            try app.nodeDies(.after_save, "orders/main");
            try std.testing.expectError(error.NoAnswer, app.send(order));
            _ = try app.sendUntilAnswered(order);
            const all = try app.sendUntilAnswered(.{ .path = "/actor/orders/main" });
            try std.testing.expectEqualStrings("tea\n", all.body);
        }
    }.run);
}
```

**C**, on Linux and macOS: compile `wasmkeep_test_kit.c` with your test. A test
returns 0 when all is well.

```c
#include <string.h>
#include "wasmkeep_test_kit.h"

static int an_order_sent_again_is_kept_once(wk_test_app *app, void *data) {
  (void)data;
  wk_test_request order = {
      .method = "POST", .path = "/actor/orders/main", .headers = "idempotency-key: k1\r\n", .body = "tea"};
  wk_test_response r;
  wk_test_node_dies(app, WK_AFTER_SAVE, "orders/main");
  if (wk_test_send(app, &order, &r) == 0) return 1; /* no answer: it may have happened */
  if (wk_test_send_until_answered(app, &order, &r) != 0) return 1;
  wk_test_response_free(&r);
  if (wk_test_get_until_answered(app, "/actor/orders/main", &r) != 0) return 1;
  int wrong = strcmp(r.body, "tea\n") != 0;
  wk_test_response_free(&r);
  return wrong;
}

int main(void) {
  return wk_with_app("wasmkeep.toml", NULL, an_order_sent_again_is_kept_once, NULL) != 0;
}
```

For D and MoonBit, use any of these.

## Choose the moment

| Rust | TypeScript, Python | The node dies |
| --- | --- | --- |
| `Before::Save` | `before: "save"` | before the write is in the bucket. The write is lost |
| `After::Save` | `after: "save"` | when the write is in the bucket. The answer is lost |

The client sees the same thing in both: no answer. The [API
reference](../reference/api.md#tests-in-which-a-node-dies) has the names in
every language.

- **If the node never dies, the test fails.** The actor's name is probably
  wrong.
- **`Before::Save` finds answers that come too early.** With a plain write, a
  client can hear `201` for something that is then lost. Use a [durable
  write](what-saved-means.md) there.
- A request ends after one minute at most.

## Test every death

`every_death` finds all the writes of your test. Then it runs the test again for
each write, once with a death before it and once after:

```rust
every_death("wasmkeep.toml", |app| {
    let order = app.post("/actor/orders/main").header("idempotency-key", "k1").body("tea");
    assert_eq!(order.send_until_answered().status(), 200); // as a client does
    assert_eq!(app.get("/actor/orders/main").send_until_answered().text(), "tea\n");
});
```

```ts
await everyDeath("wasmkeep.toml", async (app) => {
  const order = { method: "POST", headers: { "idempotency-key": "k1" }, body: "tea" };
  assert.equal((await app.fetchUntilAnswered("/actor/orders/main", order)).status, 200); // as a client does
  assert.equal(await (await app.fetchUntilAnswered("/actor/orders/main")).text(), "tea\n");
});
```

A failure says where:
`the node died after save 1 of 1 was in the bucket, one of orders/main`. Each
run takes about 3 seconds, so a test with ten writes takes a minute.

**Each actor must save the same number of times in each run.** Do not use random
numbers of requests, or an alarm that may or may not come. Otherwise the test
fails and says so.

For a class with [`writes = "batched"`](what-saved-means.md#batched-writes), use
`TestApp` and one death at a time. A `peer-held` class behaves as `strict` here,
because there is no second node.

[`examples/orders`](../../examples/orders) has both kinds of test, and one that
shows what goes wrong without the ID.

## An app with a front, or with secrets

Requests go to the front, as a client's do. Name the actor as the front calls
it, such as `todos/alice`. Values come from `.env.local`, or from the test,
which wins:

```rust
let shop = Project::at("..").value("TOKENS", "alice:0123456789abcdef0123456789abcdef");
let app = TestApp::start(shop);
```

```ts
const app = await TestApp.start("..", { values: { TOKENS: "alice:0123456789abcdef0123456789abcdef" } });
```

```python
TestApp("..", values={"TOKENS": "alice:0123456789abcdef0123456789abcdef"})
```

```go
app := testkit.Start(t, "..", testkit.Value("TOKENS", "alice:0123456789abcdef0123456789abcdef"))
```

If your app has several crates, put the tests in one more, as in
[`examples/todo-front/deaths`](../../examples/todo-front/deaths). For a
WebSocket, open your own at `app.url()`. It closes when the node dies.

## What it does not test

- **Deaths between two writes,** such as during a call to a payment service. One
  node dies at a time, at a write.
- **Real waiting times.** A new node takes over in about 1.3 seconds here, and
  in 15 seconds or more in production. An overdue alarm fires within half a
  second here, and within 10 seconds there.
- **Alarms far in the future.** You cannot move the clock.
- **[Encryption](../deploy/encrypting-an-app.md).** Data is never encrypted
  here, even with a secrets key. A missing key in production does not show.
- **Outside services.** Calls are real, or go to a fake of yours. To allow one
  on this machine:
  `Project::at(path).serve(&["--allow-outbound", "127.0.0.1"])`, or
  `TestApp.start(path, { serve: ["--allow-outbound", "127.0.0.1"] })`.

On a very busy machine, a node can lose its actors on its own. The kit notices,
and tries that case up to three times. Then it says that the machine is too
slow, not that your app is wrong.

The kit keeps its files in `.wasmkeep/test-kit`, beside your `wasmkeep.toml`.
They include the values that you gave it.
