# Test what a death leaves

A node can die at any moment: a machine fails, a process is killed. Your app is right if a
client that gets no answer can send the same again. The test kit runs your app on a real
node and kills it at a write, in your own test runner, without Docker and without a bucket.

It needs the `wasmkeep` command of the SDK's version, on `PATH` or named by `WASMKEEP_BIN`.
Your app is the [`wasmkeep.toml`](../project-file.md) that you have, in any language: the
test speaks HTTP to it.

```toml
[dev-dependencies]
wasmkeep-sdk = { version = "0.27.0", features = ["test-kit"] }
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

In Python, with unittest, pytest or another:

```python
from wasmkeep.test_kit import NoAnswer, TestApp

def test_an_order_sent_again_is_kept_once():
    with TestApp("wasmkeep.toml") as app:
        order = lambda: app.post("/orders", "tea", {"idempotency-key": "k1"})
        app.node_dies(after="save", actor="orders/main")
        with pytest.raises(NoAnswer):
            order()
        assert order().status == 200
        assert app.get("/orders").text() == "tea\n"
```

In Go, with `go test`:

```go
import "github.com/wasmkeep/wasmkeep/sdks/go/testkit"

func TestAnOrderSentAgainIsKeptOnce(t *testing.T) {
	app := testkit.Start(t, "wasmkeep.toml")
	order := testkit.Request{Method: "POST", Path: "/orders", Body: "tea",
		Header: map[string]string{"idempotency-key": "k1"}}
	app.NodeDies(testkit.AfterSave, "orders/main")
	if _, err := app.Send(order); err == nil {
		t.Fatal("an answer")
	}
	app.SendUntilAnswered(order)
	if all := app.SendUntilAnswered(testkit.Request{Path: "/orders"}).Text(); all != "tea\n" {
		t.Fatal(all)
	}
}
```

In Zig, with `zig test` (`--dep test_kit -Mtest_kit=PATH/test_kit.zig`; it needs no other file
of the SDK):

```zig
const kit = @import("test_kit");
const key = [_]std.http.Header{.{ .name = "idempotency-key", .value = "k1" }};

test "an order sent again is kept once" {
    try kit.withApp("wasmkeep.toml", .{}, {}, struct {
        fn run(_: void, app: *kit.App) !void {
            const order: kit.Request = .{ .method = .POST, .path = "/orders", .headers = &key, .body = "tea" };
            try app.nodeDies(.after_save, "orders/main");
            try std.testing.expectError(error.NoAnswer, app.send(order));
            _ = try app.sendUntilAnswered(order);
            const all = try app.sendUntilAnswered(.{ .path = "/orders" });
            try std.testing.expectEqualStrings("tea\n", all.body);
        }
    }.run);
}
```

In C, on Linux and macOS, with any test runner or none: compile `wasmkeep_test_kit.c` with your
test. A failed `assert` ends the process, so a test is a function that returns 0 when all is
well, and something else when not.

```c
#include "wasmkeep_test_kit.h"

static int an_order_sent_again_is_kept_once(wk_test_app *app, void *data) {
  (void)data;
  wk_test_request order = {
      .method = "POST", .path = "/orders", .headers = "idempotency-key: k1\r\n", .body = "tea"};
  wk_test_response r;
  wk_test_node_dies(app, WK_AFTER_SAVE, "orders/main");
  if (wk_test_send(app, &order, &r) == 0) return 1; /* no answer: it may have happened */
  if (wk_test_send_until_answered(app, &order, &r) != 0) return 1;
  wk_test_response_free(&r);
  if (wk_test_get_until_answered(app, "/orders", &r) != 0) return 1;
  int wrong = strcmp(r.body, "tea\n") != 0;
  wk_test_response_free(&r);
  return wrong;
}

int main(void) {
  return wk_with_app("wasmkeep.toml", NULL, an_order_sent_again_is_kept_once, NULL) != 0;
}
```

The test need not be in your app's language: an app in C, or in D or MoonBit, which have no kit
of their own, is tested from any of these.

The names in the rest of this page are Rust's; [the API reference](../reference/api.md) has
each beside those of the other languages.

`Before::Save` (`before: "save"`) kills the node before the write is in the bucket: nothing is left of it.
`After::Save` (`after: "save"`) kills it once the write is there. The client gets no answer in either, and
cannot tell them apart. That is what your app has to bear.

A death that never comes fails the test: the actor's name was wrong, say, and nothing was
tested. A request ends after a minute at most, with or without a node; one that is sent until it
is answered counts an answer that was cut as none.

**An answer can come before the save.** A plain write is saved after the event, so a client
can be told `201` for what is lost with the node
([what saved means](../what-saved-means.md)). That is what `Before::Save` finds in such an
app: what is answered must be there. A durable write (`exec_durable`) is in the bucket before
its answer.

## Values, and an app with a front

What the project [`requires`](../project-file.md) needs a value. `.env.local` reaches the
front and every class, as with `wasmkeep dev`. A test can give its own, over those:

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

A request goes to the front, as a client's does. The actor whose write counts is named as the
front calls it, `todos/alice`. An app of several crates has its tests in one more:
[`examples/todo-front/deaths`](../../examples/todo-front/deaths). For a WebSocket, open one of
your own at `app.url()`: it closes with the node.

## Every death

You need not know where a death hurts. `every_death` runs a test and notes what the app
saves, runs it once more to see that it saves the same, and then once for each write and each
of the two moments, with the app as it was deployed:

```rust
every_death("wasmkeep.toml", |app| {
    let order = app.post("/orders").header("idempotency-key", "k1").body("tea");
    assert_eq!(order.send_until_answered().status(), 200); // as a client does
    assert_eq!(app.get("/orders").send_until_answered().text(), "tea\n");
});
```

```ts
await everyDeath("wasmkeep.toml", async (app) => {
  const order = { method: "POST", headers: { "idempotency-key": "k1" }, body: "tea" };
  assert.equal((await app.fetchUntilAnswered("/orders", order)).status, 200); // as a client does
  assert.equal(await (await app.fetchUntilAnswered("/orders")).text(), "tea\n");
});
```

One that fails says where: `the node died after save 1 of 1 was in the bucket, one of
orders/main`. Allow some 3 s for each: an app that saves ten times in a test takes a minute.

**A test has to save the same each time.** If it does not, it fails and says so, since a death
that never came has tested nothing: no random number of requests, no alarm that may come or not.
Each actor has to save as often as before; in which order two actors save that work at once does
not matter. A class with `writes = "batched"` answers before it saves, and saves several answers
at once: its saves are not where its answers are. Test such a class with `TestApp`, one death at
a time. A class with `writes = "peer-held"` saves as a strict one does here: there is no second
node to hold its writes.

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
- **It encrypts nothing.** [An app's state can be encrypted in your bucket](../deploy/encrypted-state.md), if you turn it
  on there. The kit has a bucket of its own, in memory, and the state is in the clear there, also if you
  give its node a secrets key. An app does not see the difference; a key that is missing in production shows only there.
- **What your app calls outside is the real thing,** or a fake of yours. For one on this
  machine: `Project::at(path).serve(&["--allow-outbound", "127.0.0.1"])`, or
  `TestApp.start(path, { serve: ["--allow-outbound", "127.0.0.1"] })`.
- **A machine that stands still, or is too busy,** for most of a second makes a node give up its
  actors, as a long pause does in production. The kit notices and runs that case again, says
  so, and after three tries says that rather than that your app is wrong. On CI runners with
  four cores it was not once needed in twelve rounds of the tests of two examples, nor with
  eight busy loops beside them.

Its files are in `.wasmkeep/test-kit` beside your `wasmkeep.toml`: compiled components, and for
each running test the disk of its node and the values that you gave it. Tests of one project
build one after another and then run side by side.
