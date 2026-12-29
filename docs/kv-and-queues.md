# Key-value and queues

WasmKeep has no KV store or queue built into the platform. The Rust SDK
builds both from actors: a **KV shard** and a **queue** are ordinary
actors with an SQLite table, reached with `actors.call`. They get what
every actor gets (replication, failover, alarms, access rules) and have the
same limits. Why, and what a platform primitive would change, is in
[ADR 0015](adr/0015-kv-and-queues-as-sdk-patterns.md). A working app:
[`examples/jobs`](../examples/jobs).

The shard and queue classes are written with the Rust SDK. Callers can
be Rust or any other SDK: the [TypeScript](#typescript),
[Python](#python), [Go](#go), [C](#c), [Zig](#zig), [D](#d) and
[MoonBit](#moonbit) SDKs have the same
clients and talk to the same Rust classes.

Those callers need no Rust toolchain: a release carries the two classes
of [`examples/jobs`](../examples/jobs) already built, as `kv.wasm` (the
ready-made shard) and `queue.wasm` (its queue class: three attempts, a
short backoff, pull-only except `queue/jobs`, which pushes to
`app/worker`), in its archive `wasmkeep-components-<version>.tar.gz`, with the
notices of the libraries compiled into them.
[The example's README](../examples/jobs/README.md#run-it) builds them from
a clone instead.

```bash
# $v: the version of your wasmkeep binary, 0.27.0 or later
c=wasmkeep-components-$v
curl -fsSL "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$c.tar.gz" |
  tar xz --strip-components=1 "$c/kv.wasm" "$c/queue.wasm"
wasmkeep serve --actor kv=kv.wasm --actor queue=queue.wasm --actor app=your-app.wasm \
  --access kv=internal --access queue=internal
```

## Key-value

Deploy a shard class: a component that exports the SDK's ready-made shard.

```rust
use wasmkeep_sdk::kv::Shard;
wasmkeep_sdk::export!(Shard);
```

Serve it as class `kv` (`--actor kv=...`, plus `--access kv=internal`), and
use it from any other actor:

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

- **Keys** are bytes, up to 1 KiB (`&str` works). **Values** up to
  16 MiB less 64 KiB. This leaves room for the SQL result and reply.
  The fixed shard reads larger values written by older releases in parts.
  For values over 16 MiB less 20 bytes, upgrade both shard and client.
  The first reply gives the version, expiry and length. A second call
  reads the bytes at that version. If the key changes or expires between
  calls, the read fails and you can retry it. The shard can replace or
  delete a value without loading the old one.
- **Shards**: a key lives in shard `fnv1a(key) % n`. Every caller must use
  the same `n`, and changing it needs a migration, so pick it generously
  (shards cost nothing while idle).
- **Versions** change on every write and are never reused within a shard,
  even after a delete, or after `wasmkeep actor restore`: a store that was
  put back goes on from the clock, so its versions jump to about
  1,798,000,000,000,000. Compare them, and do not count with them. A write
  with `durable: false` that a node's death loses takes its version with it,
  and that one can come again.
- **Expiry**: an expired key reads as absent; the shard's alarm deletes it.
  A TTL header that is present but not a whole number of milliseconds
  that fits in 64 bits is answered `400`: the write is refused rather than
  stored without expiry.
- **Read cache**: `Client::with_read_cache(ms)` serves `get` from memory
  in the caller's instance for up to `ms`. Age starts just before sending
  the get, put or delete, including when the cached answer is absence.
  A put without a TTL updates it
  and a delete caches absence. After a put with a TTL, the next `get` asks
  the shard for the value and its expiry. The TTL starts when the shard
  runs the write. `get_fresh` skips the cache. The cache is shared by the
  instance's clients of a class, and every write to a key, through any of
  them (with or without a cache, whatever its outcome), drops the key's
  cached entry before it is sent. It holds at most 4,096 entries and 4 MiB
  (each entry counts its class, key and value); a larger value is not
  cached, and when an insert would pass either bound, expired entries go
  first, then everything. Every SDK uses the same bounds and rule. It is
  lost with the instance (hibernation, a failed event, a deploy).
- For a shard with code of its own (extra checks, other tables), call the
  functions in `kv::shard` from your handler instead of exporting `Shard`.

### A store on a map (preview)

A store can also spread its keys over a **map** of shards
instead of a fixed count, and an operator or the app can split and merge
the map's ranges while it serves
([ADR 0049](adr/0049-sharding-on-the-directory.md)). A map
can also reshard itself by size, once given a policy (below). The map is published in a directory actor; each shard serves a
key only from a range its own database says it serves, and refuses
otherwise, so a key is served by at most one shard at any time. A worked
app, with an HTTP API and operator calls: [`examples/sharded-kv`](../examples/sharded-kv).

Deploy two internal classes: the mapped store, whose actors are the map's
keeper (`kv/users`) and its shards (`kv/users.0`, `kv/users.1`, ...), and
the directory (`directory/shard:users`).

```rust
// The kv class: the keeper and the shards share it.
use wasmkeep_sdk::kv::MappedShard;
wasmkeep_sdk::export!(MappedShard);
```

```rust
// The directory class.
use wasmkeep_sdk::directory::Directory;
wasmkeep_sdk::export!(Directory);
```

No Rust toolchain is needed: from 0.20 a release carries both classes
[as components](#the-map-without-a-rust-toolchain). Then, from any other actor:

```rust
use wasmkeep_sdk::{directory::Keep, kv, shard::Admin};

let admin = Admin::new("kv", "users");
admin.setup(8)?;                             // repeat on Error::NotBuilt
let users = kv::Client::on_map("kv", "users").route(kv::Route::Shape(8));
let v1 = users.put("user:42", b"Ada")?;
users.compare_and_set("user:42", Some(v1), b"Ada L.")?;

// Behind the app's own administration check:
let op = admin.split(0, 1 << 59)?;           // granted; poll admin.summary()
admin.merge(1 << 59, Keep::Left)?;           // once the split has ended
```

- **The client** has the same calls, options and errors as the fixed-count
  one, plus `kv::Error::Closed` when a key's range stays refused for the
  whole retry time (`retry_for`, 10 s by default). A refused request was
  not applied and is retried on the right shard; a failed call is not.
- **Routes**: `Route::Directory` (the default) asks the directory before
  every request; `Route::Shape(n)` computes the map `setup(n)` builds and
  asks the directory only on a refusal; `Route::Snapshot(map)` uses a copy
  that a refusal replaces.
- **A split or a merge** returns an operation number once the keeper
  grants it, before it completes; one change per map runs at a time. The
  range being moved is unavailable for a bounded time; other ranges keep
  serving, the source's own included: it pauses between two pages of the
  copy so that their requests run. `admin.cancel(op)`, with that number, is
  accepted only before the change's seal. After an error, call it again: it
  answers `false` once that change is over.
- **Status**: `admin.summary()` reads the keeper and the map and asks no
  shard, so poll it; `admin.source()` adds the source's view of the change
  (its step, pages, `delta`), one call to the source; `admin.sizes()`
  counts each shard's rows (a scan per shard); `admin.status()` is
  `source()` and the sizes.
- **Which shard answered**: after a key request, `client.last_answered()`
  names the shard that served it and the map version of the range it
  served from (the shard's `wasmkeep-shard-version` header; none from a
  shard before 0.16.1), for a log that checks no key was served by two
  shards under one version.
- **Lists** cover each serving range once, but are not a snapshot across
  shards.
- **TypeScript** calls a map: `kv.Client.onMap("kv", "users")` and `new
  shard.Admin("kv", "users")`, with versions and hash points as `bigint`
  ([the TypeScript SDK](../sdks/typescript/README.md)). Its own class of the
  store, `kv.defineMapped()`, went in 0.22:
  [use the components](#from-the-typescript-classes-to-the-components).
- **Go** calls a map: `kv.NewMap("kv", "users", ...)` and
  `shard.NewAdmin("kv", "users", ...)` ([Go](#go)).
- **Python** calls a map: `kv.MapClient("kv", "users")` and
  `shard.Admin("kv", "users")` ([Python](#python)).
- **C and Zig** call a map: `wk_kv_map_client("kv", "users")`
  and `wk_shard_admin_of("kv", "users")` ([C](#c)), `wk.kv.MapClient` and
  `wk.shard.Admin` ([Zig](#zig)).
- **Versions**: from 0.16 the map's wire (`wasmkeep-shard/v1/`) is frozen,
  so shards and callers built from different SDK releases work together
  and can be rebuilt in any order
  ([ADR 0049's amendment](adr/0049-sharding-on-the-directory.md#amendment-of-2026-12-14-the-v1-wire-is-settled)).
  A refusal may name the shard a range went to, and the 0.16 client then
  tries that shard first; a 0.16 shard names it only at the end of a
  change.
- **By size, by itself** (off by default):
  `admin.auto(Policy::default())?` has the keeper read every shard's size
  every 5 minutes, split a shard above 64 MiB and merge two neighbours
  under 16 MiB together for 6 readings, one change at a time, 10 minutes
  apart at least, up to 64 shards. It stops rather than insist (a held
  map, a `check` line, a single key above `split_above`, a change not
  committed); `admin.summary().auto` says why, and only `auto` starts it
  again. `admin.auto_off()` turns it off; a change it started finishes.
  The keeper must be built with the Rust SDK of 0.17 or later. After an
  upgrade or a rollback of the keeper's class, call `admin.summary()`:
  the keeper's next event wakes a policy left on, and the summary shows
  whether it runs.
  **With a policy on, hold the map before any restore**, `actor restore`
  of one shard included: a change may be in flight that nobody started
  ([back up and restore](deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).
- **Set no `expire-after-idle` on the store's class or the directory's.** From 0.18.3
  the limit does not apply to a map. Before, a node deletes each shard, the keeper and
  the directory that nobody used for that long: the keys read as absent, and the map
  takes writes as a new one
  ([has it happened?](deploy/backup-and-restore.md#when-an-idle-limit-deleted-parts-of-a-map)).
- **An `aside` range** left by a `repair` is reopened or dropped with
  `admin.clear_aside(highest, shard, lo, how)` while the map is held.
- **After restoring an app with a sharded store, hold the map and have its
  [operator](#the-operator-of-a-map) check it**
  ([back up and restore](deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).

#### The map without a Rust toolchain

From 0.20 a release carries the map's classes, built from
[`examples/sharded-kv`](../examples/sharded-kv): `sharded-kv.wasm` (the shards
and their keeper), `directory.wasm` (the published map) and `map-operator.wasm`
([its operator](#the-operator-of-a-map)). From 0.27 they are in the archive
`wasmkeep-components-<version>.tar.gz`, with the notices of the libraries in them.

```bash
# $v: the version of your wasmkeep binary, 0.27.0 or later
c=wasmkeep-components-$v
curl -fsSL "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$c.tar.gz" |
  tar xz --strip-components=1 "$c/sharded-kv.wasm" "$c/directory.wasm" "$c/map-operator.wasm"
```

Name them in the app's [`wasmkeep.toml`](project-file.md), beside your own class,
in whatever language that is:

```toml
[classes.kv]
component = "sharded-kv.wasm"
access = "internal"

[classes.directory]
component = "directory.wasm"
access = "internal"

[classes.operator]
component = "map-operator.wasm"
access = "internal"

[classes.app]
component = "app.wasm"
access = "open"
```

Without the file, the same for one node is `wasmkeep serve --actor
kv=sharded-kv.wasm --actor directory=directory.wasm --actor operator=map-operator.wasm --actor
app=app.wasm --access kv=internal --access directory=internal --access operator=internal`. **In TypeScript**
([`examples/ts-sharded-kv`](../examples/ts-sharded-kv)):

```ts
import { defineActor, kv, shard } from "@wasmkeep/sdk";

const users = kv.Client.onMap("kv", "users").route({ kind: "shape", count: 2 });
const admin = new shard.Admin("kv", "users");

export default defineActor({
  fetch(req) {
    if (req.path === "/setup") return `${admin.setup(2)} shards\n`; // once; again if it says that it is not built
    const version = users.put("user:42", "Ada");                    // a bigint, once durable
    users.compareAndSet("user:42", version, "Ada L.");
    return new TextDecoder().decode(users.get("user:42")?.value);
  },
});
```

**In Go** ([`examples/go-sharded-kv`](../examples/go-sharded-kv)):

```go
var (
	users = kv.NewMap("kv", "users", wasmkeep.Actors).Route(shard.Shape(2))
	admin = shard.NewAdmin("kv", "users", wasmkeep.Caller)
)

func fetch(req *wasmkeep.Request) wasmkeep.Response {
	if req.Path == "/setup" { // once; again if it says that it is not built
		if _, err := admin.Setup(2); err != nil {
			return wasmkeep.Text(503, err.Error())
		}
	}
	if _, err := users.Put("user:42", []byte("Ada")); err != nil {
		return wasmkeep.Text(503, err.Error())
	}
	return wasmkeep.Text(200, "saved\n")
}
```

Both examples have the whole of it: keys, listings, splits, merges, the policy,
`check` and `repair`. [Python](../examples/py-sharded-kv),
[C](../examples/c-sharded-kv) and [Zig](../examples/zig-sharded-kv) have one too.

What you choose, and where:

| | |
| --- | --- |
| The classes' names | Any. The store's is the first argument of the client and of `Admin`; the directory's is `directory`, or what `with_directory_class` says (`directoryClass`, `withDirectoryClass` in TypeScript), in the client and in `Admin` alike |
| Maps | Any number in one class: the map's name is the second argument |
| Shards | `setup(n)`, then splits and merges, by hand or by the policy of `admin.auto`. A key's place is a hash of it, the same in every SDK; it cannot be chosen |
| Who may call | `access = "internal"`: every actor of the app, nobody from outside. The components have no narrower rule |
| Holding a map after a restore | `WASMKEEP_SHARD_HOLD=users` in the store class's configuration (`config`) |
| Limits | Keys up to 1 KiB, values up to 16 MiB less 64 KiB, 4,096 ranges in a map |
| Not to be chosen | How a change copies: pages of up to 4,096 rows and 1 MiB, and at most 5 s with the moving range closed before it opens again |

A class of your own around the store (another rule for callers, other tables, other
sizes of a change) is still written with the Rust SDK: `kv::mapped`.

#### The operator of a map

`map-operator.wasm` checks and repairs a map, and says in words what to do next. It
needs an operator's call: it keeps nothing, does nothing by itself, and changes a map only
while the map is held. One actor of the class serves each map, `operator/users`.

**Deploy it with the map, not on the day of a restore.** `wasmkeep deploy` warns when an
app has a map and no operator. If it is missing when you need it, add it in the deploy that
sets the hold, or once `wasmkeep actor restore` says that it is done. Never between the two:
another deploy makes a restore that waits refuse.

```rust
use wasmkeep_sdk::shard::operator::Operator;

let operator = Operator::new("kv", "users");       // the store's class, the map
let found = operator.check(Some(7))?;               // 7: what `actor list --map` prints
for line in &found.lines { println!("{}", line.text); }
for text in &found.advice { println!("-> {text}"); }
let done = operator.repair(7, b"", b"")?;           // with the map held
```

Every SDK has the same three calls and the same answer:

| | |
| --- | --- |
| Rust | `shard::operator::Operator::new("kv", "users")`: `check`, `repair`, `clear_aside` |
| TypeScript | `new shard.Operator("kv", "users")`: `check`, `repair`, `clearAside` |
| Python | `shard.Operator("kv", "users")`: `check`, `repair`, `clear_aside` |
| Go | `shard.NewOperator("kv", "users", wasmkeep.Caller)`: `Check`, `Repair`, `ClearAside` |
| C | `wk_map_operator_of("kv", "users")`: `wk_map_operator_check`, `_repair`, `_clear_aside` |
| Zig | `wk.shard.Operator.init("kv", "users")`: `check`, `repair`, `clearAside` |

The advice names Rust's calls: `Admin::repair(7)` is `operator.repair(7, ...)`.

- `clean` is true when nothing is left but to lift the hold.
- **`newer` is not empty:** the repair stopped and changed nothing more. These rows would be
  left behind. Export the shards, compare, then call `repair` with `accept`: it goes on only
  if they are still exactly those rows. A range that says `serves` is one that the repair would
  take from the shard that serves it, mostly because the directory was put back: read the
  advice first.
- **Without the hold** `repair` changes nothing and asks for nothing: its report says `not-held`.
- **`again` is not empty:** there is more to do than one call has time for (about 20 s). Keep
  the map held, and call `repair` with it, and with the same `accept`, in another request.
- **Lost in the middle,** or an error: keep the map held and call it again.
- **Several maps,** as after a restore of the whole app: each has its own operator, so call
  them in a loop, with one hold for all (`WASMKEEP_SHARD_HOLD=*`). One that stops keeps no
  other from its repair, and one that is clean already takes a moment. A repair can take 20 s:
  begin none that your event has no time for. The example does it in
  [`admin/repair-all`](../examples/sharded-kv/README.md#after-a-restore).
- Every actor of the app may call it, and its front; nobody from outside, whatever the
  class's `access`. `OPERATOR_CALLERS=admin` in its configuration allows those classes only.
  **Add `_command` to it for `wasmkeep map check` and `map repair`** (`OPERATOR_CALLERS=admin,_command`): by that name a
  command calls. `_front` is the app's front.
  In a later version the shards will take the steps of a repair from the operator alone.
- **The class is named `operator`,** and its `access` is `internal`: `wasmkeep deploy` warns
  otherwise. An outside request is refused in any case, but would create an actor.
- **One or the other, never both on one map:** the operator, or `repair` from the app's own
  SDK. An app that is built with 0.19 repairs in the order of 0.19 and does not see all that
  the shards say.
- **Its release** is that of the shards or a later one. It refuses to repair a map with a part
  that is built with a later SDK. Never upgrade while a map is held.

#### From the TypeScript classes to the components

The TypeScript SDK had both classes until 0.21, as `kv.defineMapped()` and `directory.define()`. Those that are
deployed run on, and the map moves by one deploy: give the classes of the same names the
components, both in the same deploy. The rows, their versions, the ranges set aside
and the map stay as they are, and a split or a merge in progress goes on where it was.
This is tested with maps written by 0.18.7 and 0.19.0, stopped at each step of a split
and of a merge. Your app's calls do not change.

- **Both classes, not one.** With the store alone in Rust, a change that has begun
  ends, but a new one waits for a directory of 0.19 (`old-directory`).
- **`allow` and `config` of `kv.defineMapped`** have no counterpart in the component
  (the table above). A class that needs them is written with the Rust SDK.
- **To check or repair such a map before it moves,** deploy `map-operator.wasm` and call `shard.Operator`: tested with
  shards of 0.19.0 and 0.20.2, one of them put back. The `check` and `repair` of `shard.Admin` went with the classes.
- **The way back is not tested.** Take a [backup](deploy/backup-and-restore.md) first.
- **The directory of an aggregation tree or of a big room** (`directory.define()`) is
  `directory.wasm` too. The tree's own classes [are `tree.wasm`](designing-for-hot-actors.md#add-into-an-aggregation-tree)
  from 0.21, and the room's `big-room.wasm`.

## Queues

Deploy a queue class. Its settings are code, and may depend on the queue's
name:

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

Producers send to it:

```rust
let emails = wasmkeep_sdk::queue::Client::new("queue/emails");
let id = emails.send(b"welcome ada@example.com")?;     // once durable
emails.send_delayed(b"reminder", 3_600_000)?;
emails.send_batch(&[b"a".as_slice(), b"b"])?;         // one write, all or none
```

**Push** (a queue with a consumer): its alarm delivers batches to the
consumer, which answers one outcome per message:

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

**Pull** (any queue): lease, then ack or retry.

```rust
let inbox = wasmkeep_sdk::queue::Client::new("queue/inbox");
for message in inbox.lease(10, 30_000)? {     // up to 10, hidden for 30 s
    handle(&message.body);
    inbox.ack(&message)?;                     // false if the lease ran out
}
```

`Config` sets the batch size (10), the visibility timeout (30 s), the
attempts before a message is dead-lettered (5) and the retry backoff (1 s
doubling to 5 min). `Client::stats` counts ready, delayed, in-flight and
dead messages. `Client::dead_letters` lists the dead ones with the reason.

A message can hold up to 16 MiB less 64 KiB. A send takes at most
1,000 messages, and the whole request including framing must fit in
16 MiB. One oversized message rejects the whole send. A lease, a push
delivery or a dead-letter listing can return fewer rows than requested.
It takes the first messages in order that fit the byte budget, up to
1,000. A message left for the next batch keeps its attempt count.
The queue keeps up to 4 KiB of a consumer's error for the dead letter,
less if an older message needs the space.

An SDK before 0.26 stored messages up to almost 16 MiB. One very close to that
stopped its queue: every lease failed on it, and those behind it waited. Now
it goes out if it is at least 128 bytes below 16 MiB. A larger one fits in no call. The queue
moves it to the dead letters without counting an attempt, and goes on. `dead_letters`
of a client lists it with an empty body, `body_omitted` and the reason `too large: ... bytes`; the
queue's own class gets the whole body from `store::dead_letters`. Of a reason, a listing gives the first 8 KiB.

`dead_letters` starts at the oldest each time. From 0.27, `dead_letters_after` goes on from a
place, and `delete_dead_letters` deletes the ones that you have dealt with (up to 1,000, in one durable write):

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

The place goes over the letters that are there. One that comes meanwhile can be before it, with a smaller id in the same
millisecond, or after a clock was set back. To follow new ones, start again from `0, 0` each time. A limit of 0 is refused: its
page would look like the end.

To send one again, `send` its body, then delete it. If the actor stops between the two, it is there twice, so
nothing is lost.

**Never send one again that has `body_omitted`.** Its body did not fit in the call, and the empty one is only in its place: with
an empty message sent and the letter deleted, the message is gone. Recover it in the queue's own class first: there
`store::dead_letters_after(failed_at, id - 1, 1)` has the whole body. Handle it there, or keep it in an object store, or send it in
parts, as it is too large for one message. Then delete the letter. A message that was sent empty has no body either, and not this flag.

The class makes an index for these pages when it starts. In a database that is full, or with more than 250,000 dead letters or
512 MiB of them, it goes without. Pages then read every letter, and take longer; near 1 GiB on a slow node one can run out of the
[time that an event has for SQL](reference/cli.md). The next build that you deploy tries again. If your class has statements of its own in
`on_init`, put them before `queue::store::init`: the index can use up what is left of that time.

The queue's class needs an SDK from 0.27 too: an older one refuses both calls, and the error says so. The other SDKs have
the same two: `deadLettersAfter` and `deleteDeadLetters` in TypeScript, Zig and D, `DeadLettersAfter` and `DeleteDeadLetters` in Go,
`dead_letters_after` and `delete_dead_letters` in Python and MoonBit, `wk_queue_get_dead_letters_after` and `wk_queue_delete_dead_letters` in C.

## TypeScript

For queues and a store with a fixed shard count, the TypeScript SDK
(`@wasmkeep/sdk`) has the **client side** only: the
`kv` client, the `queue` client and `queue.handleDelivery` for push
consumers. For a [store on a
map](#the-map-without-a-rust-toolchain) too, use the client and the components of a
release. The shard and queue classes stay Rust: deploy them as the
components from [`examples/jobs`](../examples/jobs), `kv`
([`examples/jobs/kv`](../examples/jobs/kv), the SDK's ready-made shard)
and `queue` ([`examples/jobs/queue`](../examples/jobs/queue), or your own
Rust queue class when you need other settings), built from a clone or
[downloaded from a release](#key-value-and-queues), and call them from a
TypeScript actor. The wire protocol, the shard hash and the status codes
are the same byte for byte in every SDK, so callers in any language share
the same data. [`examples/ts-jobs`](../examples/ts-jobs) is the jobs app in
TypeScript.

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
    store.compareAndSet("user:43", undefined, "Bob"); // only if absent
    store.putWith("session:9", "...", { ttlMs: 60_000, durable: true });
    store.deleteIf("user:43", 7);                     // only at that version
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

The names and semantics follow the Rust ones (`getFresh`,
`withReadCache(ms)`, `stats()`, `deadLetters(limit)`, `settle(items)`),
with these differences:

- **Numbers, not 64-bit integers.** Versions, ids, times and counts are
  `number`s. The wire still carries 64-bit integers; a version or id past
  2^53 - 1 (which a shard or queue does not reach in practice) makes the
  reply malformed. A malformed write reply raises `call`, a malformed
  read reply raises `refused`.
- **Errors are exceptions**: `KvError` (`kind`: `conflict`,
  `key-too-long`, `storage`, `call`, `refused`, with `status` for
  `refused`) and `QueueError` (`storage`, `call`, `refused`), with the
  Rust messages. A negative or fractional count, delay or limit throws a
  `RangeError` before any call.
- **Keys and values** are strings (sent as UTF-8, so the same key reaches
  the same shard from Rust) or `Uint8Array`s; values come back as
  `Uint8Array`.
- **A throwing delivery handler** makes `fetch` answer 500: the queue
  retries the whole batch with its backoff.

## Python

The Python SDK (`sdks/python`, module `wasmkeep`) has the same **client
side**: `kv`, `queue` and `queue.handle_delivery`, talking to the same Rust
shard and queue classes (deploy them as in [TypeScript](#typescript)) with
the same protocol, hash and statuses. [`examples/py-jobs`](../examples/py-jobs)
is the jobs app in Python.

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
        store.compare_and_set("user:43", None, "Bob")    # only if absent
        store.put_with("session:9", "...", ttl_ms=60_000, durable=True)  # expect="any" | "absent" | a version
        store.delete_if("user:43", 7)                    # only at that version
        page = store.list("user:", None, 100)            # bytes keys, in byte order

        message_id = emails.send("welcome ada@example.com")
        emails.send_delayed("reminder", 3_600_000)
        emails.send_batch(["a", "b"])                    # one write, all or none

        for message in inbox.lease(10, 30_000):
            inbox.ack(message)                           # False if the lease ran out
        return "ok\n"
```

The names and semantics follow the Rust ones (`get_fresh`,
`with_read_cache(ms)`, `stats()`, `dead_letters(limit)`, `settle(items)`),
with these differences:

- **Integers are exact.** Versions, ids, times and counts are Python
  `int`s, so nothing is rounded. Since an `int` has no bounds, a count,
  delay, limit or version outside what Rust's `u32` or `u64` would hold
  raises `ValueError` before any call.
- **Errors are exceptions**: `KvError` (`kind`: `conflict`,
  `key-too-long`, `storage`, `call`, `refused`, with `status` for
  `refused`) and `QueueError` (`storage`, `call`, `refused`), with the
  Rust messages as `str(e)`.
- **Options are keyword arguments**: `put_with(key, value, expect=,
  ttl_ms=, durable=)`, where `expect` is `"any"`, `"absent"` or a version.
  `list(prefix, after, limit)` defaults to every key (`b""`), from the start,
  100 at a time.
- **Outcomes** are `"ack"`, `"retry"` or `queue.RetryAfter(ms)`; records
  (`Entry`, `Message`, `Settlement`, `Stats`, `DeadLetter`) are frozen
  dataclasses with snake_case fields (`expires_at`, `enqueued_at`,
  `in_flight`, `failed_at`).
- **Keys and values** are `str` (sent as UTF-8, so the same key reaches the
  same shard from Rust) or `bytes`; values come back as `bytes`.
- **A raising delivery handler** makes `fetch` answer 500: the queue
  retries the whole batch with its backoff.

The Python SDK also calls a [store on a map](#a-store-on-a-map-preview)
and an [aggregation tree](designing-for-hot-actors.md#add-into-an-aggregation-tree). Deploy the classes of
both [from a release](#the-map-without-a-rust-toolchain), and call them from Python. `kv.MapClient` is the mapped client,
`shard.Admin` the operator's calls, `directory.Client` reads a map, and
`aggregate.Client` adds to a tree
([`examples/py-sharded-kv`](../examples/py-sharded-kv)):

```python
from wasmkeep import aggregate, kv, shard

admin = shard.Admin("kv", "users")
admin.setup(8)                                   # repeat on ShardError "not-built"
users = kv.MapClient("kv", "users", route=shard.Shape(8))
v1 = users.put("user:42", "Ada")
users.compare_and_set("user:42", v1, "Ada L.")
op = admin.split(0, 1 << 59)                     # behind the app's own check
operator = shard.Operator("kv", "users")         # after a restore, with the map held
found = operator.check(highest)                  # found.clean, found.advice; then operator.repair(highest)

views = aggregate.Client("views", route=aggregate.Leaves(8))
views.add(client_ip, [("total", 1)])
[total] = views.read(["total"])                  # Total(count, sum), or None
```

The calls, routes and errors are Rust's (`KvError` "closed" after
`retry_for_ms`, 10 s by default; `shard.Shape`, `Snapshot` and
`Directory`; `move_boundary`, `summary`, `source`, `sizes`, `status`, `cancel`, `repair`), and only a shard's
refusal is retried: a failed call is never sent again. An add the leaf
never ran (its queue full, or `503` without the host's
`x-wasmkeep-outcome: unknown`) goes to the next leaf once; one that may
have run is never resent.

## Go

The [Go SDK](../sdks/go) (for TinyGo) has the **client side**, like
TypeScript: the `kv` client, the `queue` client and
`queue.HandleDelivery` for push consumers, talking to the Rust shard and
queue classes from [`examples/jobs`](../examples/jobs) with the same
protocol, hash and status codes. The clients send through a `call.Caller`:
`wasmkeep.Caller`, the SDK's own call to another actor
([`examples/go-jobs`](../examples/go-jobs) is the jobs app in Go).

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

The names and semantics follow the Rust ones (`GetFresh`,
`WithReadCache(ms)`, `Retry`, `RetryAfter`, `Settle`, `Stats`,
`DeadLetters(limit)`), with these differences:

- **Errors are values**: `*kv.Error` (`Kind`: `Conflict`, `KeyTooLong`,
  `Storage`, `Call`, `Refused`, with `Status` for `Refused`) and
  `*queue.Error` (`Storage`, `Call`, `Refused`), with the Rust messages.
  `errors.Is(err, kv.ErrConflict)` matches by kind; `errors.As` gives the
  fields.
- **Zero values are the defaults.** `kv.PutOptions{}` is a durable,
  unconditional write without expiry: `Local: true` asks for a local
  write (Rust's `PutOptions::local()`), and a `TTLMs` of nil means no
  expiry (`kv.TTL(0)` expires the key at once). The zero `kv.Expect` is `kv.Any()`, the
  zero `queue.Outcome` is `queue.Ack()`.
- **Keys are strings** (any bytes, so the same bytes reach the same shard
  from every SDK); values and bodies are `[]byte`. `List` and `ListAfter`
  replace Rust's `Option` for `after`.
- **The delivery helper does not touch HTTP**: it takes the
  `x-wasmkeep-caller` header (`""` when absent) and the body, and returns
  the status, content type and body to answer. A handler that panics
  traps the event: the queue retries the whole batch with its backoff.
- **For TinyGo**: the clients avoid reflection-heavy packages (no
  `fmt`), so they suit TinyGo's `wasip2` target, and their unit tests run
  with plain `go test`.

The Go SDK also calls a [store on a map](#a-store-on-a-map-preview)
and an [aggregation tree](designing-for-hot-actors.md#add-into-an-aggregation-tree). Deploy the classes of
both [from a release](#the-map-without-a-rust-toolchain), and call them from Go. `kv.NewMap` is the mapped client,
`shard.NewAdmin` the operator's calls, `directory.New` reads a map, and
`aggregate.New` adds to a tree
([`examples/go-page-views`](../examples/go-page-views)):

```go
import (
	"github.com/wasmkeep/wasmkeep/sdks/go/aggregate"
	"github.com/wasmkeep/wasmkeep/sdks/go/kv"
	"github.com/wasmkeep/wasmkeep/sdks/go/shard"
	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

admin := shard.NewAdmin("kv", "users", wasmkeep.Caller)
_, err := admin.Setup(8)                            // repeat on shard.ErrNotBuilt
users := kv.NewMap("kv", "users", wasmkeep.Actors).Route(shard.Shape(8))
v1, err := users.Put("user:42", []byte("Ada"))
_, err = users.CompareAndSet("user:42", kv.Version(v1), []byte("Ada L."))
op, err := admin.Split(0, 1<<59)                    // behind the app's own check
operator := shard.NewOperator("kv", "users", wasmkeep.Caller) // after a restore, with the map held
found, err := operator.Check(&highest)              // found.Clean, found.Advice; then operator.Repair(highest, nil, nil)

views := aggregate.New("views", wasmkeep.HeaderCaller).Route(aggregate.Leaves(8))
err = views.Add(clientIP, []aggregate.Amount{{Series: "total", Amount: 1}})
totals, err := views.Read([]string{"total"})        // []*aggregate.Total, nil if never seen
```

The calls, routes and errors are Rust's (`kv.ErrClosed` after `RetryFor`,
10 s by default; `shard.Shape`, `Snapshot` and `Directory`;
`MoveBoundary`, `Status`, `Cancel`, `Repair`), and only a shard's refusal is
retried: a failed call is never sent again. The aggregation client takes a
`call.HeaderCaller` (`wasmkeep.HeaderCaller`): it reads the host's
`x-wasmkeep-outcome` header to tell an add that never ran, which it sends
to the next leaf once, from one that may have run, which it never resends.

## C

The C SDK ([`sdks/c`](../sdks/c), declared in `wasmkeep_kv.h`, which
`wasmkeep.h` includes) has the same client side as TypeScript: the `wk_kv`
client, the `wk_queue` client and `wk_queue_handle_delivery` for push
consumers, speaking the same protocol to the same Rust classes.
[`examples/c-jobs`](../examples/c-jobs) is the jobs app in C. Compile
`wasmkeep_kv.c`, `wasmkeep_wire.c`, `wasmkeep_workflow.c` and
`wasmkeep_patterns.c` with `wasmkeep.c` (the examples' `build.sh` do).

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

The names follow the Rust ones (`wk_kv_get_fresh`, `wk_kv_with_read_cache`,
`wk_kv_delete_if`, `wk_queue_send_delayed`, `wk_queue_send_batch`,
`wk_queue_lease`, `wk_queue_ack`, `wk_queue_retry`, `wk_queue_settle`,
`wk_queue_get_stats`, `wk_queue_get_dead_letters`), with these
differences:

- **Errors are values**: each call returns `false` (or `-1`) and fills an
  optional `wk_kv_error` / `wk_queue_error` with a kind
  (`WK_KV_CONFLICT`, `WK_KV_KEY_TOO_LONG`, `WK_KV_STORAGE`, `WK_KV_CALL`,
  `WK_KV_REFUSED` with `status`; `WK_QUEUE_STORAGE`, `WK_QUEUE_CALL`,
  `WK_QUEUE_REFUSED`) and the Rust message. A refusal's message keeps at
  most 400 bytes of the answer, unchanged (not made valid UTF-8).
- **Ownership is explicit**: what comes back with memory (an entry, keys,
  messages, dead letters) is freed with its `_free` function; returned
  bytes are NUL-terminated as well. Clients borrow their class name or
  address. `wk_queue_send_batch` and `wk_queue_settle` write into arrays
  the caller sizes. A missing settlement flag fails the call.
- **Keys and values are `wk_bytes`** (`wk_str` for a C string), 64-bit
  integers are `uint64_t`, and options are optional pointers (`NULL`: an
  absent key for `compare_and_set`, the queue's backoff for `retry`).
- **A delivery handler returns `false`** to fail the batch (500, retried
  with the queue's backoff), where Rust panics and TypeScript throws.

`wk_response_header(&r, "etag", v)` adds a header to a response (the
jobs app's `etag`).

The C SDK also calls a [store on a map](#a-store-on-a-map-preview)
and an aggregation tree (declared in `wasmkeep_patterns.h`), deployed as
[a release's components](#the-map-without-a-rust-toolchain): `wk_kv_map` is the mapped client, `wk_shard_admin`
the operator's calls, `wk_directory` reads a map, and `wk_aggregate` adds
to a tree ([`examples/c-sharded-kv`](../examples/c-sharded-kv)):

```c
wk_shard_admin admin = wk_shard_admin_of("kv", "users");
wk_shard_error serr;
uint64_t have;
wk_shard_admin_setup(&admin, 8, &have, &serr);         /* repeat on WK_SHARD_NOT_BUILT */
static wk_kv_map users;                                 /* owns a snapshot route's map */
users = wk_kv_map_client("kv", "users");
wk_kv_map_route_shape(&users, 8);
wk_kv_map_put(&users, wk_str("user:42"), wk_str("Ada"), &v1, &err);  /* WK_KV_CLOSED after retry_for_ms */
wk_map_operator medic = wk_map_operator_of("kv", "users"); /* after a restore, with the map held */
wk_map_answer found;
if (wk_map_operator_check(&medic, &highest, &found, &serr)) /* found.clean, found.advice */
  wk_map_answer_free(&found);

wk_aggregate views = wk_aggregate_client("views");
wk_aggregate_route_leaves(&views, 8);
wk_aggregate_amount amounts[] = {{"total", 1}};
wk_aggregate_error aerr;
wk_aggregate_add(&views, wk_str(client_ip), amounts, 1, &aerr);
```

The calls, routes, errors and retries are Go's (`wk_shard_admin_split`,
`_merge`, `_move_boundary`, `_cancel`, `_summary`, `_source`, `_sizes`,
`wk_shard_admin_get_status`, `_repair`, `_policy`, `_auto`), in C terms:
results that hold memory have a `_free` function, and the clients borrow
their names. `wk_call_response_header` reads a call's response headers,
which the aggregation client needs for `x-wasmkeep-outcome`.

## Zig

The Zig SDK ([`sdks/zig`](../sdks/zig)) wraps the C clients, with Zig
errors and slices: `wk.kv.Client`, `wk.queue.Client` and
`wk.queue.handleDelivery`. [`examples/zig-jobs`](../examples/zig-jobs) is
the jobs app in Zig.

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

The differences from Rust are the C ones, in Zig terms:

- **Errors**: `wk.kv.Error` (`Conflict`, `KeyTooLong`, `Storage`, `Call`,
  `Refused`) and `wk.queue.Error` (`Storage`, `Call`, `Refused`); the
  message and status of the last failure are `wk.kv.lastError()` /
  `lastStatus()` (and the same in `wk.queue`).
- **Ownership**: entries, key pages, leased messages and dead letters have
  `deinit`; `sendBatch` and `settle` take an allocator for the slice they
  return.
- **A delivery handler** returns an `Outcome`, or an error union of one:
  an error makes `handleDelivery` return it, so `fetch` answers 500 and the
  queue retries the batch with its backoff.

The Zig SDK also wraps the C SDK's pattern callers:
`wk.kv.MapClient` (with `error.Closed`), `wk.shard.Admin`,
`wk.directory.Client` and `wk.aggregate.Client`
([`examples/zig-sharded-kv`](../examples/zig-sharded-kv)):

```zig
const admin = wk.shard.Admin.init("kv", "users");     // comptime constants are fine
const operator = wk.shard.Operator.init("kv", "users");
const views = wk.aggregate.Client.init("views").routeLeaves(8);
var users: wk.kv.MapClient = undefined;                // owns a snapshot route's map

fn example() !void {
    _ = try admin.setup(8);                           // repeat on error.NotBuilt
    users = wk.kv.MapClient.init("kv", "users");
    users.routeShape(8);
    _ = try users.put("user:42", "Ada");
    try views.add("10.0.0.7", &.{.{ .series = "total", .amount = 1 }});
    var found = try operator.check(highest);          // after a restore: found.clean(), found.advice()
    defer found.deinit();
}
```

## D

The D SDK's clients are in
[`wasmkeep_clients.d`](../sdks/d/wasmkeep_clients.d) (build it and
`wasmkeep_wire.d` beside `wasmkeep.d`): `kvClient`, `queueClient` and
`handleDelivery`, in the SDK's `-betterC` style. Its protocol code is its
own, checked against the same golden bytes as the other SDKs'.
[`examples/d-jobs`](../examples/d-jobs) is the jobs app in D.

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

The differences from Rust:

- **Errors**: an operation returns `false` (or -1 where it otherwise
  answers 1 or 0) and sets `lastError()`, worded as in Rust, and
  `lastErrorKind()`: `conflict`, `key-too-long`, `call` or `refused`.
- **Memory**: what the clients return (entries, key pages, leased messages,
  dead letters) lives until the event ends, like the SDK's other results;
  nothing is freed by hand. The read cache is the instance's.
- **Names**: `delete` is a D keyword, so it is `remove` and `removeIf`;
  `version` is one too, so fields are `version_`.

## MoonBit

The MoonBit SDK's clients are part of its `wasmkeep` package
([`clients.mbt`](../sdks/moonbit/wasmkeep/clients.mbt)), over its pure
`wire` package (checked against the same golden bytes as the other
SDKs'): `KvClient`, `QueueClient` and `handle_delivery`.
[`examples/moonbit-jobs`](../examples/moonbit-jobs) is the jobs app in
MoonBit.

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

The differences from Rust:

- **Errors**: the clients raise `ClientError`: `Conflict`, `KeyTooLong`,
  `CallFailed(message)` or `Refused(status, message)`; `message()` is the
  Rust SDK's text. A delivery handler that raises fails the event, so the
  queue retries the batch with its backoff.
- **Keys** are strings, sent as their UTF-8 bytes (what the shard hash and
  the byte order of a listing see); values and bodies are `Bytes`.
- **Options** are labelled arguments: `put(key, value, expect=Absent,
  ttl_ms=60000, local_ack=true)`, `lease(max=10, visibility_ms=30000)`.

## Consistency and failure

- **Per key, strongly consistent.** A shard handles one operation at a
  time, so reads see the latest write and compare-and-set is exact. Only
  the optional read cache serves older values, up to its age.
- **Durable when acknowledged.** `put`, `delete` and `send` return once
  the write is in the bucket (fsynced on a node without one), unless a
  local write is asked for (`PutOptions::local()`).
- **No transactions across keys**, across shards, or between a KV write or
  a send and the caller's own database. If the caller's event fails after
  calling, the call's write stays: treat it as a side effect, like
  outbound HTTP.
- **A failed call is ambiguous.** A queue operation or KV write that
  returns `Error::Call` may have taken effect. This includes a timeout,
  an answer marked `x-wasmkeep-outcome: unknown`, a storage failure
  (even after commit) and a malformed acknowledgement. For a mutation,
  `Refused` means the request was rejected before the write. Re-read before
  retrying a compare-and-set. A repeated send may queue a second copy.
- **Delivery can repeat.** A push send commits the messages and the
  earliest alarm together. A lease commits the attempt and visibility
  deadline before returning or calling the push consumer. After a lost
  ack, expiry or failover, redelivery uses the same `id` and a higher
  `attempt`. A lost lease reply still consumes an attempt. Record the
  ids you handled in the same event as the work.
- **Only a live lease settles.** An ack or retry names its lease
  (`id`, `attempt`). It returns `false` for attempt zero, at or after the
  visibility deadline, or once that lease has settled. The first
  successful retry consumes the lease without spending another attempt.
  A push delivery is not held to the deadline: the queue waits for the
  consumer, and nobody else can lease the messages meanwhile.
  After the last attempt, the next lease moves the message to dead letters.
- **Upgrades and rollback.** The queue adds a `settled_attempt` column.
  Older SDKs ignore it and still increment the attempt on each lease.
  A worker can finish a live lease across an upgrade or a rollback. A
  rollback restores the older settlement rules. Rows that an SDK before 0.26 wrote
  cannot distinguish a scheduled retry from a live lease. So if a worker
  returned a message with a delay before the upgrade, and then
  acknowledges the same attempt after all, the message is deleted, as it was
  before 0.26. That ends when the delay is over. The other
  choice was to refuse the acknowledgement of every lease that is out at the upgrade: then work
  that is done would be done again, for every queue, to guard against a worker that says
  both of one attempt. Before restoring a historical snapshot, stop workers and discard
  outstanding leases. A restore can rewind attempts on existing rows.
- **A message id is never used again,** not after `wasmkeep actor restore`
  either (from 0.19.3): a queue that was put back goes on from the clock, so
  its ids jump once, to about 1,798,000,000,000,000. A worker's ack for a
  message that the restore took back then does nothing, and a new message is
  no duplicate of one that a consumer recorded. A queue class built with an
  SDK before 0.19.3 gives the ids again: stop its workers before the restore,
  and drop from what its consumers recorded the ids above the highest one that
  the queue had at that moment.
- **Ordering**: oldest visible first; FIFO only with one consumer, batches
  of one and no retries.
- **Failover**: a shard or queue is one actor, unavailable while another
  node takes it over: 15 to about 16 s after its node's last heartbeat,
  then a restore ([how](cluster.md#how-it-works),
  [measured on actors](benchmarks.md#two-hours-on-0182-killing-a-node-every-three-minutes)). Pending
  push deliveries and expiry are alarms, fired after a failover as for
  any actor ([Alarms](concepts.md#alarms)).

## Limits

- **Throughput** per shard and per queue is about one durable write per
  bucket round trip. A durable write took 54 ms at the median with nodes
  next to an OVHcloud bucket (49 ms in a later run), 81 ms from a desktop
  to the same store and 587 ms from a desktop to R2
  ([measured](benchmarks.md#three-nodes-against-a-real-bucket)): roughly
  18 writes a second next to the bucket, under 2 from a desktop to R2.
  Those figures come from the actor soak; shards and queues were not
  benchmarked on their own. Each send, lease or settlement that changes
  rows waits for one durable write per batch. An empty poll that moves
  nothing to dead letters skips that wait. At 54 ms per write, one queue
  could lease about 18 batches a second in isolation, or about 9 if each
  lease is followed by one batch settlement, before sends, consumer time
  and other work. Allow for the commit time in the visibility timeout. Spread
  hot keys over more shards, split a busy queue into several (by key
  hash), batch sends, or use local writes where losing the last write in a
  node crash is acceptable.
- **Each operation is one call**, which holds the caller's event while it
  runs. A push delivery holds the queue's event while the consumer runs:
  keep consumers short, or pull.
- **No re-entry**: a consumer must not call the queue that is delivering to
  it (the call is refused); a shard must not call itself through KV.
- **Outside clients** get `403` from shards and queues (they answer only
  `actors.call`). Serve their classes with `--access CLASS=internal` as
  well, so outside requests never create an actor.

If these limits get in the way, say so in an issue: a platform primitive
can replace the actors behind the same `Client` API
([ADR 0015](adr/0015-kv-and-queues-as-sdk-patterns.md#the-stable-part)).
