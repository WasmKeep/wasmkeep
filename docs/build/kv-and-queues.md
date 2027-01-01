# Key-value and queues

Share small values between actors, and hand work from one actor to another. Both
are ordinary actors that you deploy with your app: a release has them already
built, so you need no Rust. Your code calls them with a client, in any language.

- **[Key-value](#key-value):** one value for each key, conditional writes,
  expiry.
- **[Queues](#queues):** messages delivered at least once, retries, dead
  letters.
- **[Sharded maps](sharded-maps.md)** (preview): a key-value store whose
  number of shards can change.

A complete app: [`examples/jobs`](../../examples/jobs) in Rust, and in
[TypeScript](../../examples/ts-jobs), [Python](../../examples/py-jobs),
[Go](../../examples/go-jobs), [C](../../examples/c-jobs),
[Zig](../../examples/zig-jobs), [D](../../examples/d-jobs) and
[MoonBit](../../examples/moonbit-jobs).

## Deploy the classes

```bash
v=0.31.1   # the version your nodes run
c=wasmkeep-components-$v
curl -fsSL "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$c.tar.gz" |
  tar xz --strip-components=1 "$c/kv.wasm" "$c/queue.wasm"
wasmkeep serve --actor kv=kv.wasm --actor queue=queue.wasm --actor app=your-app.wasm \
  --access kv=internal --access queue=internal
```

In an app with a [project file](../reference/project-file.md), name them there,
with `access = "internal"`. Outside requests are then refused before an actor is
created.

`queue.wasm` makes three attempts, with pauses of a second at most and a
visibility timeout of 5 seconds. Only `queue/jobs` pushes, to `app/worker`. For
other settings, [write your own queue class](#a-queue-class-of-your-own).

## Key-value

```rust
use wasmkeep_sdk::kv::{self, PutOptions};

let kv = kv::Client::new("kv", 8);          // 8 shards: kv/shard-0 .. kv/shard-7
let v1 = kv.put("user:42", b"Ada")?;         // the new version, once durable
let entry = kv.get("user:42")?;             // Some(Entry { value, version, expires_at })
kv.compare_and_set("user:42", Some(v1), b"Ada L.")?;   // Err(Conflict) if it moved
kv.compare_and_set("user:43", None, b"Bob")?;          // only if absent
kv.put_with("session:9", b"...", PutOptions { ttl_ms: Some(60_000), ..PutOptions::default() })?;
kv.delete("user:43")?;
let page = kv.list("user:", None, 100)?;    // keys with that prefix, in byte order
```

**Choose the number of shards once, and generously.** Every caller must use the
same number. Changing it needs a migration, and an idle shard costs nothing. If
you cannot choose, look at [sharded maps](sharded-maps.md).

- **Keys** are up to 1 KiB, **values** up to 16 MiB less 64 KiB.
- **Versions** change at every write and are never used again in a shard,
  except after a local write (`PutOptions::local()`) that was lost with its node.
  Compare them; do not count with them. They jump after an `actor restore`.
- **Expiry:** an expired key reads as absent.
- **Read cache:** `with_read_cache(ms)` answers `get` from the caller's memory
  for up to that time, so a value can be that old. Your own writes update or
  clear it. `get_fresh` skips it. It holds 4,096 entries and 4 MiB at most.

For checks or tables of your own, export `kv::Shard` from a Rust class, or call
the functions in `kv::shard` from your handler.

## Queues

Send:

```rust
let emails = wasmkeep_sdk::queue::Client::new("queue/emails");
let id = emails.send(b"welcome ada@example.com")?;     // once durable
emails.send_delayed(b"reminder", 3_600_000)?;
emails.send_batch(&[b"a".as_slice(), b"b"])?;         // one write, all or none
```

**Pull:** take messages, do the work, then acknowledge them.

```rust
let inbox = wasmkeep_sdk::queue::Client::new("queue/inbox");
for message in inbox.lease(10, 30_000)? {     // up to 10, hidden for 30 s
    handle(&message.body);
    inbox.ack(&message)?;                     // false if the lease ran out
}
```

**Push:** the queue calls your consumer with a batch, and you answer for each
message.

```rust
use wasmkeep_sdk::queue::{self, Outcome};

// In the consumer's handler:
if queue::is_delivery(&request) {
    queue::handle_delivery(request, out, |_queue, message| {
        match send_email(&message.body) {
            Ok(()) => Outcome::Ack,
            Err(_) => Outcome::Retry(None),   // the queue's backoff
        }
    });
    return;
}
```

**A message can come twice,** with the same `id` and a higher `attempt`. Record
the queue and the ids that you handled in the same durable transaction as the
work.

A message can have 16 MiB less 64 KiB. A send takes up to 1,000 messages and 16
MiB in all; one that is too large refuses the whole send. A lease can give fewer
messages than you asked for.

### A queue class of your own

The settings are in the class, in Rust, and can depend on the queue's name:

```rust
use wasmkeep_sdk::queue::{self, Config};
use wasmkeep_sdk::{actors, http};

struct Queue;

fn config() -> Config {
    match actors::self_address().name.as_str() {
        "emails" => Config::new().consumer("mailer/main"),  // push
        _ => Config::new(),                                 // pull only
    }
}

impl wasmkeep_sdk::Actor for Queue {
    fn on_init() -> Result<(), String> {
        queue::store::init().map_err(|e| e.to_string())
    }
    fn on_alarm() -> Result<(), String> {
        queue::store::on_alarm(&config()).map_err(|e| e.to_string())
    }
}

impl http::Guest for Queue {
    fn handle(request: http::IncomingRequest, out: http::ResponseOutparam) {
        queue::store::handle(&config(), request, out);
    }
}

wasmkeep_sdk::export!(Queue);
```

| Setting of `Config` | Default |
| --- | --- |
| Batch size | 10 |
| Visibility timeout | 30 s |
| Attempts, before the dead letters | 5 |
| Pause before a retry | 1 s, doubling up to 5 min |

### Dead letters

A message that used all its attempts becomes a dead letter, with the reason.
`dead_letters` lists the oldest. To go through all of them:

```rust
let jobs = wasmkeep_sdk::queue::Client::new("queue/jobs");
let (mut failed_at, mut id) = (0, 0);         // from the oldest
loop {
    let page = jobs.dead_letters_after(failed_at, id, 100)?;
    let Some(last) = page.last() else { break };   // an empty page is the end
    (failed_at, id) = (last.failed_at, last.message.id);
    let whole = page.iter().filter(|d| !d.body_omitted);   // see below
    let done: Vec<u64> = whole.filter(|d| handled(d)).map(|d| d.message.id).collect();
    jobs.delete_dead_letters(&done)?;         // one flag for each: whether it was there
}
```

- **To send one again,** `send` its body, then delete it. If your code stops
  between the two, it is there twice, and nothing is lost.
- **Never do that with one that has `body_omitted`.** Its body was too large for
  the call, and the empty one only stands in its place: you would lose the
  message. Read it in the queue's own class with
  `store::dead_letters_after(failed_at, id - 1, 1)`. Save it elsewhere, or send
  it in parts, then delete the letter.
- To look for new ones later, start again from `0, 0`.
- `stats` counts the ready, delayed, leased and dead messages.
- With more than 250,000 dead letters, or 512 MiB of them, the listing becomes
  slow. In a class of your own, put your statements in `on_init` before
  `queue::store::init`.

## In other languages

The calls and rules are those of Rust. The [API
reference](../reference/api.md#key-value) has each name in each language. What
follows is one example for each, and what differs. In every language, a consumer
that fails makes the queue retry the whole batch.

### TypeScript

```ts
import { defineActor, kv, queue } from "@wasmkeep/sdk";

const store = new kv.Client("kv", 8);             // the same shard count as every other caller
const emails = new queue.Client("queue/emails");
const inbox = new queue.Client("queue/inbox");

export default defineActor({
  fetch(req) {
    // A push consumer: one outcome per message.
    if (queue.isDelivery(req)) {
      return queue.handleDelivery(req, (_queue, message) => "ack"); // or "retry", or { retryAfterMs: 500 }
    }

    // Calls to shards and queues run in an event, never at module level.
    const v1 = store.put("user:42", "Ada");           // the new version, once durable
    const entry = store.get("user:42");               // { value: Uint8Array, version, expiresAt? } or undefined
    store.compareAndSet("user:42", v1, "Ada L.");     // throws KvError (kind "conflict") if it moved
    const bob = store.compareAndSet("user:43", undefined, "Bob"); // only if absent
    store.putWith("session:9", "...", { ttlMs: 60_000, durable: true });
    store.deleteIf("user:43", bob);                   // only at that version
    const page = store.list("user:", undefined, 100); // Uint8Array keys, in byte order

    const id = emails.send("welcome ada@example.com");
    emails.sendDelayed("reminder", 3_600_000);
    emails.sendBatch(["a", "b"]);                     // one write, all or none

    for (const message of inbox.lease(10, 30_000)) {
      inbox.ack(message);                             // false if the lease ran out
    }
    return "ok\n";
  },
});
```

- Errors are exceptions: `KvError` and `QueueError`, with a [`kind`](#errors). A
  negative or fractional number throws a `RangeError`.
- Keys and values are strings or `Uint8Array`; values come back as `Uint8Array`.

### Python

```python
from wasmkeep import Actor, kv, queue

store = kv.Client("kv", 8)                       # the same shard count as every other caller
emails = queue.Client("queue/emails")
inbox = queue.Client("queue/inbox")


class App(Actor):
    def fetch(self, req):
        # A push consumer: one outcome per message.
        if queue.is_delivery(req):
            return queue.handle_delivery(req, lambda _queue, m: "ack")  # or "retry", or queue.RetryAfter(500)

        # Calls to shards and queues run in an event, never at module level.
        v1 = store.put("user:42", "Ada")                 # the new version, once durable
        entry = store.get("user:42")                     # Entry(value=b"Ada", version, expires_at) or None
        store.compare_and_set("user:42", v1, "Ada L.")   # raises KvError (kind "conflict") if it moved
        bob = store.compare_and_set("user:43", None, "Bob")  # only if absent
        store.put_with("session:9", "...", ttl_ms=60_000, durable=True)  # expect="any" | "absent" | a version
        store.delete_if("user:43", bob)                  # only at that version
        page = store.list("user:", None, 100)            # bytes keys, in byte order

        message_id = emails.send("welcome ada@example.com")
        emails.send_delayed("reminder", 3_600_000)
        emails.send_batch(["a", "b"])                    # one write, all or none

        for message in inbox.lease(10, 30_000):
            inbox.ack(message)                           # False if the lease ran out
        return "ok\n"
```

- Errors are exceptions: `KvError` and `QueueError`, with a [`kind`](#errors). A
  number out of range raises `ValueError`.
- Keys and values are `str` or `bytes`; values come back as `bytes`.

### Go

```go
import (
	"errors"

	"github.com/wasmkeep/wasmkeep/sdks/go/kv"
	"github.com/wasmkeep/wasmkeep/sdks/go/queue"
	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

store := kv.New("kv", 8, wasmkeep.Caller)
v1, err := store.Put("user:42", []byte("Ada"))      // the new version, once durable
entry, err := store.Get("user:42")                  // *kv.Entry, nil if absent
_, err = store.CompareAndSet("user:42", kv.Version(v1), []byte("Ada L."))
if errors.Is(err, kv.ErrConflict) { /* it moved */ }
_, err = store.CompareAndSet("user:43", kv.Absent(), []byte("Bob"))
_, err = store.PutWith("session:9", []byte("..."), kv.PutOptions{TTLMs: kv.TTL(60_000)})
keys, err := store.List("user:", 100)               // in byte order; ListAfter pages

emails := queue.New("queue/emails", wasmkeep.Caller)
id, err := emails.Send([]byte("welcome ada@example.com"))
ids, err := emails.SendBatch([][]byte{[]byte("a"), []byte("b")})

inbox := queue.New("queue/inbox", wasmkeep.Caller)
messages, err := inbox.Lease(10, 30_000)
for _, m := range messages {
	acked, err := inbox.Ack(m)                      // false if the lease ran out
}

// A push consumer, in the Fetch hook:
if queue.IsDelivery(req.Method, req.Path) {
	body, err := req.ReadBody()
	if err != nil {
		return wasmkeep.Text(400, "could not read the request\n")
	}
	reply := queue.HandleDelivery(queue.CallerFrom(req.Headers), body,
		func(_ string, m queue.Message) queue.Outcome { return queue.Ack() }) // or queue.Retry(), queue.RetryAfter(500)
	return wasmkeep.Bytes(reply.Status, reply.ContentType, reply.Body)
}
```

- Errors are `*kv.Error` and `*queue.Error`, with a [`Kind`](#errors). Test them
  with `errors.Is(err, kv.ErrConflict)`.
- `kv.PutOptions{}` is a durable write without condition or expiry.
  `Local: true` asks for a local write.

### C

Compile `wasmkeep_kv.c`, `wasmkeep_wire.c`, `wasmkeep_workflow.c` and
`wasmkeep_patterns.c` with `wasmkeep.c`.

```c
#include "wasmkeep.h"

static const wk_kv store = {.class_name = "kv", .shards = 8};  /* or wk_kv_client("kv", 8) */
static const wk_queue emails = {.address = "queue/emails"};

wk_kv_error err;
uint64_t v1;
wk_kv_put(&store, wk_str("user:42"), wk_str("Ada"), &v1, &err);  /* false on failure: err.kind, err.message */
wk_kv_entry entry;
if (wk_kv_get(&store, wk_str("user:42"), &entry, &err) == 1) {  /* 1 found, 0 absent, -1 failed */
  /* entry.value (wk_bytes), entry.version, entry.expires_at (0: never) */
  wk_kv_entry_free(&entry);
}
wk_kv_compare_and_set(&store, wk_str("user:42"), &v1, wk_str("Ada L."), NULL, &err);  /* WK_KV_CONFLICT if it moved */
wk_kv_compare_and_set(&store, wk_str("user:43"), NULL, wk_str("Bob"), NULL, &err);    /* only if absent */
wk_kv_put_options opts = {.has_ttl = true, .ttl_ms = 60000};  /* zeroed: no condition, durable */
wk_kv_put_with(&store, wk_str("session:9"), wk_str("..."), &opts, NULL, &err);
wk_kv_keys page;
if (wk_kv_list(&store, wk_str("user:"), NULL, 100, &page, &err)) wk_kv_keys_free(&page);

uint64_t id;
wk_queue_error qerr;
wk_queue_send(&emails, wk_str("welcome ada@example.com"), &id, &qerr);

/* A push consumer: one outcome per message; return false to fail the batch. */
static bool work(const char *queue, const wk_queue_message *m, wk_queue_outcome *outcome, void *ctx) {
  *outcome = wk_queue_ack_outcome();  /* or wk_queue_retry_outcome(), wk_queue_retry_after(500) */
  return true;
}

wk_response wk_fetch(wk_request *req) {
  if (wk_queue_is_delivery(req)) return wk_queue_handle_delivery(req, work, NULL);
  return wk_reply(200, "ok\n");
}
```

- A call returns `false` or `-1` on failure and fills the error, if you give
  one.
- Free entries, keys, messages and dead letters with their `_free` function.

### Zig

```zig
const wk = @import("wasmkeep");

const store = wk.kv.Client.init("kv", 8);           // a comptime constant is fine
const emails = wk.queue.Client.init("queue/emails");

fn example() !void {
    const v1 = try store.put("user:42", "Ada");      // the new version, once durable
    if (try store.get("user:42")) |found| {          // ?Entry: value, version, expires_at
        var entry = found;
        defer entry.deinit();
    }
    _ = try store.compareAndSet("user:42", v1, "Ada L."); // error.Conflict if it moved
    _ = try store.putWith("session:9", "...", .{ .ttl_ms = 60_000 });
    var page = try store.list("user:", null, 100);   // page.len(), page.at(i)
    defer page.deinit();
    _ = try emails.send("welcome ada@example.com");
}

fn work(queue: []const u8, message: wk.queue.Message) wk.queue.Outcome {
    _ = queue;
    _ = message;
    return .ack; // or .retry, or .{ .retry_after = 500 }
}

pub fn fetch(req: *wk.Request) !wk.Response {
    if (wk.queue.isDelivery(req)) return wk.queue.handleDelivery(req, work);
    return wk.reply(200, "ok\n", .{});
}
```

- After an error, `wk.kv.lastError()` and `lastStatus()` give the text and the
  status. The same calls are in `wk.queue`.
- Call `deinit` on entries, pages, messages and dead letters.

### D

Compile [`wasmkeep_clients.d`](../../sdks/d/wasmkeep_clients.d) and
`wasmkeep_wire.d` with `wasmkeep.d`.

```d
import wasmkeep;
import wasmkeep_clients;

__gshared store = kvClient("kv", 8);                 // or .withReadCache(60_000)
__gshared emails = queueClient("queue/emails");

bool example() {
    ulong v1;
    if (!store.put("user:42", "Ada", v1)) return false; // the new version, once durable
    KvEntry e;
    if (store.get("user:42", e) == 1) { /* e.value, e.version_, e.expiresAt */ }
    ulong v2;
    if (!store.compareAndSet("user:42", Expect.at(v1), "Ada L.", v2)
            && lastErrorKind == "conflict") { /* it moved */ }
    PutOptions ttl;
    ttl.ttlMs = 60_000;
    store.put("session:9", "...", v2, ttl);
    const(ubyte)[][] page;
    store.list("user:", 100, page);
    ulong id;
    return emails.send("welcome ada@example.com", id);
}

Outcome work(const(char)[] queue, ref const QueueMessage m) {
    return Outcome.ack; // or Outcome.retry, or Outcome.retryAfter(500)
}

struct App {
    static Response fetch(ref Request req) {
        if (isDelivery(req)) return handleDelivery!work(req);
        return replyText(200, "ok\n");
    }
}

mixin Actor!App;
```

- A call returns `false` or `-1` on failure. `lastError()` and `lastErrorKind()`
  say why.
- `delete` is a keyword in D: use `remove` and `removeIf`.

### MoonBit

```moonbit
///|
let store : @wasmkeep.KvClient = @wasmkeep.KvClient::new("kv", 8) // or .with_read_cache(60000)

///|
let emails : @wasmkeep.QueueClient = @wasmkeep.QueueClient::new("queue/emails")

///|
fn example() -> Unit raise {
  let v1 = store.put("user:42", b"Ada") // the new version, once durable
  if store.get("user:42") is Some(e) { ignore(e) } // KvEntry: value, version, expires_at
  let _ = store.compare_and_set("user:42", Version(v1), b"Ada L.") catch {
    @wasmkeep.ClientError::Conflict => 0 // it moved
    e => raise e
  }
  store.put("session:9", b"...", ttl_ms=60000) |> ignore
  let page = store.list("user:", limit=100) // Array[String], byte order
  ignore(page)
  emails.send(b"welcome ada@example.com") |> ignore
}

///|
fn fetch(req : @wasmkeep.Request) -> @wasmkeep.Response raise {
  if @wasmkeep.is_delivery(req) {
    return @wasmkeep.handle_delivery(req, fn(_queue, _m) { Ack }) // or Retry, or RetryAfter(500)
  }
  @wasmkeep.reply(200, "ok\n")
}
```

- Errors are raised as `ClientError`: `Conflict`, `KeyTooLong`, `CallFailed` or
  `Refused`.
- Options are labelled arguments, such as
  `put(key, value, expect=Absent, ttl_ms=60000)`.

## What is guaranteed

- **A write is durable when it returns:** in the bucket, or on disk on a node
  without one. A local write (`PutOptions::local()`) is faster, and can be lost
  if the node dies.
- **A key is always consistent.** A read sees the latest write, and
  compare-and-set is exact. Only the read cache can give an older value.
- **No transaction across keys,** nor with your actor's own database. If your
  event fails after a `put` or a `send`, that write stays.
- **Messages are delivered at least once.** A lost reply, a lease that ran out
  or a dead server gives the message again. Each of these uses an attempt, so
  look at the [dead letters](#dead-letters): your code may never have seen one.
  The message due first comes first. Strict order needs one consumer, batches of
  one and no retries.
- **An `ack` after the lease ran out does nothing** and returns `false`. A
  pushed message has no such deadline: the queue waits for the consumer.
- **Message ids are never used again,** even after an `actor restore`; they jump
  once.

### Errors

| Kind | Meaning |
| --- | --- |
| `conflict` | Your condition did not hold |
| `key-too-long` | The key is over 1 KiB |
| `call` | No clear answer. **The write or send may have happened** |
| `refused` | A write was rejected, and nothing was written. A read got an unexpected answer. `status` says more |
| `closed` | On a sharded map: the key's range is moving. Nothing was written |
| `storage` | The store's database failed |

After `call`, read again before you repeat a compare-and-set. A repeated send
can queue a second copy. A `501` means that the class is older than its caller:
rebuild it with the caller's SDK version. It says nothing about the key.

### When a server dies

A shard or a queue is one actor. It is away until another node takes it over,
about 15 seconds ([what callers see](../operate/failover-and-scaling.md)). Then
deliveries and expiries go on.

**Before you restore a queue to an earlier moment,** stop its workers and throw
away the messages that they hold.

## Limits

- **Speed:** a shard or a queue makes about one durable write for each round
  trip to the bucket. At the 54 ms measured next to a bucket, that is about 18 a
  second. Shards and queues were not measured on their own. To go faster, use
  more shards, several queues, or `send_batch`.
- **Consumers must be short.** A push delivery holds the queue while your
  consumer runs. For long work, pull.
- **A consumer cannot call the queue that is delivering to it.** The call is
  refused.
- **Outside requests get `403`.** Only actors and the front can call.

[Busy actors](hot-actors.md) helps you split the work.

## If you cannot choose the number of shards now

Use a [sharded map](sharded-maps.md), a preview. Its shards can split and merge
while it serves. It has more parts, and more to do after a restore.

[ADR 0015](../adr/0015-kv-and-queues-as-sdk-patterns.md) explains why these are
actors and not a platform feature.
