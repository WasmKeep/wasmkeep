# Sharded maps (preview)

A **map** is a key-value store whose shards you can split and merge while it
serves. Use it when you cannot choose the number of shards now. It has more
parts, and more to do after a restore, than the [ordinary key-value store](kv-and-queues.md).

**When you restore an app with a map, or one part of a map, follow [the
procedure](../operate/backup-and-restore.md#a-sharded-key-value-store-hold-then-check).**
The map must be held before clients use it, and before you restore one part.
Otherwise acknowledged writes can be lost.

## Deploy a sharded map

```bash
v=0.31.0   # the version your nodes run
c=wasmkeep-components-$v
curl -fsSL "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$c.tar.gz" |
  tar xz --strip-components=1 "$c/sharded-kv.wasm" "$c/directory.wasm" "$c/map-operator.wasm"
```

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

Deploy all three together, the operator too: you need it after a restore. One
class can hold many maps. If the directory class has another name, tell the
client with `directory_class`, and `Admin` and `Operator` with
`with_directory_class`.

If you replace other classes on an existing map, [back it
up](../operate/backup-and-restore.md) first, keep the names, and replace both
`kv` and `directory` in one deploy. Going back is not tested. To use your own
Rust classes, export `kv::MappedShard` and `directory::Directory`, or build on
`kv::mapped`.

## Use a sharded map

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

The complete example is in [Rust](../../examples/sharded-kv),
[TypeScript](../../examples/ts-sharded-kv),
[Python](../../examples/py-sharded-kv), [Go](../../examples/go-sharded-kv),
[C](../../examples/c-sharded-kv) and [Zig](../../examples/zig-sharded-kv).

- **The client** has the calls of `kv::Client`. When a key's shard moved, it
  finds the new one and tries again, for up to 10 seconds. Then it fails with
  `closed`. A call that may have run is never sent again.
- **Routes:** `Directory` (the default) asks where a key is before every
  request. `Shape(n)` starts from the `n` of `setup(n)`, and asks only when a
  shard refuses, so it is faster. `Snapshot(map)` starts from a copy of the map.
- **A split or a merge** starts when the call returns, and ends later. Read
  `admin.summary()` to follow it. The keys that move are away for about 5
  seconds at most each time, or longer if a server dies meanwhile; the others go
  on. One change runs at a time. `admin.cancel(op)` works until the last keys are
  copied.
- **A list** is not a snapshot across shards.
- **Limits:** keys of 1 KiB, values of 16 MiB less 64 KiB, 4,096 ranges in a
  map. You cannot choose the shard of a key. `expire-after-idle` skips a map's
  actors.
- `admin.sizes()` reads every row to count them. `client.last_answered()` tells
  which shard answered.

## Split by size, automatically

`admin.auto(Policy::default())?` turns it on; it is off by default. Every 5
minutes it reads the size of each shard. It splits one above 64 MiB, and merges
two neighbours that stay under 16 MiB together for 6 readings. It makes one
change at a time, at least 10 minutes apart, up to 64 shards.

- If something is wrong, it stops. `admin.summary()?.auto` says why, and only
  `auto` starts it again. `admin.auto_off()?` turns it off; a change under way
  still ends.
- After an upgrade or a rollback of the `kv` class, call `admin.summary()` to
  wake it and see that it runs.
- **Hold the map before any restore,** of one shard too: a change can be running
  that nobody started.

## Check and repair a sharded map

From the command line, `wasmkeep map check` and `wasmkeep map repair` do it for
every map of an app. Start with [the restore
procedure](../operate/backup-and-restore.md#a-sharded-key-value-store-hold-then-check).
From code, call the operator:

```rust
use wasmkeep_sdk::shard::operator::Operator;

let operator = Operator::new("kv", "users");       // the store's class, the map
let found = operator.check(Some(7))?;               // 7: what `actor list --map` prints
for line in &found.lines { println!("{}", line.text); }
for text in &found.advice { println!("-> {text}"); }
let done = operator.repair(7, b"", b"")?;           // with the map held
```

To hold a map, set `WASMKEEP_SHARD_HOLD=users` in the store class's `config`, or
`*` for all. Clients then get `503`.

- **Without the hold,** `repair` changes nothing and answers `not-held`.
- **`clean`** is true when only the hold is left to lift.
- **`newer` is not empty:** the repair stopped, because it would leave these
  rows behind. Export the shards and compare. Read the advice, above all for a
  range that says `serves`. Then call `repair` with `accept`.
- **`again` is not empty:** one call had no time for all. Keep the map held, and
  call `repair` with it, and the same `accept`, in another request.
- **After an error,** keep the map held and call it again.
- **Never use both** the operator and the `repair` of the app's own SDK on one
  map. The advice uses Rust's names: `Admin::repair(7)` is
  `operator.repair(7, ...)`.
- `clear_aside` opens again or drops the rows that a repair set aside, with the
  map held.
- **Never upgrade while a map is held.** The operator must have the release of
  the shards or a later one.
- **Who may call it:** the app's actors and its front.
  `OPERATOR_CALLERS=admin,_command` in its configuration allows only the class
  `admin` and the `wasmkeep map` commands. `_front` is the front. Keep the class
  name `operator` and `access = "internal"`: a deploy warns otherwise.
- If you deployed no operator, add it with the deploy that sets the hold, or
  after `wasmkeep actor restore` is done. **Not in between:** another deploy
  makes a waiting restore refuse.

## Maps and counting trees in other languages

In Python, Go, C and Zig, the example also adds to a [counting
tree](hot-actors.md#count-across-many-callers).

```ts
import { defineActor, kv, shard } from "@wasmkeep/sdk";

const users = kv.Client.onMap("kv", "users").route({ kind: "shape", count: 2 });
const admin = new shard.Admin("kv", "users");      // and new shard.Operator("kv", "users")

export default defineActor({
  fetch(req) {
    if (req.path === "/setup") return `${admin.setup(2)} shards\n`; // once; again if it says that it is not built
    const version = users.put("user:42", "Ada");                    // a bigint, once durable
    users.compareAndSet("user:42", version, "Ada L.");
    return new TextDecoder().decode(users.get("user:42")?.value);
  },
});
```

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

```go
// the packages aggregate, kv, shard and wasmkeep of sdks/go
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

Every call has its name in the API reference: [the map's
client](../reference/api.md#key-value-on-a-sharded-map), [its
admin](../reference/api.md#sharded-maps-the-admin), [its
operator](../reference/api.md#sharded-maps-the-operator) and [counting
trees](../reference/api.md#counting-trees).

[ADR 0049](../adr/0049-sharding-on-the-directory.md) explains the design.
