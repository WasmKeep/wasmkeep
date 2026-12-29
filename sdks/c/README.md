# WasmKeep actors in C

Write [WasmKeep](../../README.md) actors as a few plain C functions. The SDK
is one header and its source ([`wasmkeep.h`](wasmkeep.h),
[`wasmkeep.c`](wasmkeep.c)) over the bindings `wit-bindgen c` generates,
plus the key-value and queue clients ([`wasmkeep_kv.h`](wasmkeep_kv.h),
included by `wasmkeep.h`; [`wasmkeep_kv.c`](wasmkeep_kv.c),
[`wasmkeep_wire.c`](wasmkeep_wire.c)) and the workflow client
([`wasmkeep_workflow.h`](wasmkeep_workflow.h), also included;
[`wasmkeep_workflow.c`](wasmkeep_workflow.c)) and the scaling patterns'
callers ([`wasmkeep_patterns.h`](wasmkeep_patterns.h), also included;
[`wasmkeep_patterns.c`](wasmkeep_patterns.c)); it works from C++ too.

```c
#include "wasmkeep.h"

/* Once per deployed version, before any other event: create tables here. */
void wk_init(void) {
  wk_exec("CREATE TABLE IF NOT EXISTS hits (at INTEGER NOT NULL)");
}

/* One HTTP request at a time, in arrival order: no locks needed. */
wk_response wk_fetch(wk_request *req) {
  wk_exec("INSERT INTO hits (at) VALUES (?)", wk_int(wk_now_ms()));
  long long n = wk_query_int("SELECT count(*) FROM hits");
  return wk_reply(200, "%lld hits on %s\n", n, req->path);
}

/* WebSockets: define only the hooks you need. */
void wk_ws_message(uint64_t conn, wk_bytes data, bool binary) {
  (void)conn;
  if (!binary) wk_broadcast_n(data.ptr, data.len);
}
```

A release carries this SDK as
`wasmkeep-c-sdk-<version>.tar.gz`, named in its signed `SHA256SUMS`: the
sources with the bindings already generated, and the WIT, so building needs
no clone and no wit-bindgen. Its README has the
build command for the extracted directory. `WASMKEEP_SDK_VERSION` in
`wasmkeep.h` is the release's version.

From a clone, build it with wasi-sdk's `wasm32-wasip2` target, which links
the component directly (no adapter), and serve it; see
[`examples/c-counter/build.sh`](../../examples/c-counter/build.sh), which
this follows:

```bash
wit-bindgen c crates/wasmkeep-wit/wit --world actor --out-dir gen
# WASI_SDK: a wasi-sdk 25 or later (scripts/install-wasi-sdk.sh DIR downloads one on Linux x86_64);
# on Arch, clang, lld, wasi-libc, wasi-compiler-rt and wasm-component-ld work with SYSROOT=/usr/share/wasi-sysroot.
CC=${CC:-$WASI_SDK/bin/clang}; SYSROOT=${SYSROOT:-$WASI_SDK/share/wasi-sysroot}
"$CC" --target=wasm32-wasip2 --sysroot="$SYSROOT" -O2 -mexec-model=reactor -Wl,--strip-debug \
  -Wl,--stack-first -Wl,-z,stack-size=1048576 -Igen -Isdks/c \
  app.c sdks/c/wasmkeep.c sdks/c/wasmkeep_kv.c sdks/c/wasmkeep_wire.c sdks/c/wasmkeep_workflow.c sdks/c/wasmkeep_patterns.c \
  sdks/c/wasmkeep_connect.c sdks/c/wasmkeep_db.c \
  gen/actor.c gen/actor_component_type.o -o actor.wasm
wasmkeep serve --actor hits=actor.wasm
```

**Keep `--stack-first` and the stack's size.** They give the actor 1 MiB for
its local variables, as Rust and Zig do, and put it below everything else in
memory: a call too deep, or a local array too large, traps, and the event
ends with a 500. Without them, wasi-sdk 29 links a 64 KiB stack above the
static data, and one that overflows runs over that data without an error. The
memory of a stack that is not used is not taken: a resident counter takes the
same with 64 KiB and with 1 MiB.

## API

| | |
| --- | --- |
| Hooks | `wk_init`, `wk_fetch`, `wk_alarm`, `wk_ws_open` (return false to refuse), `wk_ws_message`, `wk_ws_close`; each has a default. Without `wk_ws_open`, connections are accepted when `wk_ws_message` is defined |
| Parameters | `wk_null()`, `wk_int(i)`, `wk_real(d)`, `wk_text(s)`, `wk_text_n(s, n)`, `wk_blob(p, n)`, passed after the SQL |
| `wk_exec(sql, ...)`, `wk_exec_durable(sql, ...)` | Rows changed, or -1 (then `wk_error()`, `wk_error_kind()`) |
| `wk_query(&rows, sql, ...)` | `rows.count`, `wk_get_int` / `wk_get_text` / `wk_get(&rows, row, col)`, `wk_column(&rows, "name")`, then `wk_rows_free` |
| `wk_try_query_int(&n, sql, ...)` | First column of the first row; false if the query failed or gave no row |
| `wk_query_int(sql, ...)` | The same as its result, for a query that always gives a row: a failure, or no row, ends the event |
| `wk_alarm_set(ms)`, `wk_alarm_get(&ms)`, `wk_alarm_clear()` | The actor's single alarm, ms since the Unix epoch |
| `wk_call(address, method, path, body, len, &resp)` | Calls another actor; `resp.status`, `resp.body`, then `wk_call_response_free` |
| `wk_call_with_headers(address, method, path, headers, count, body, len, &resp)` | The same with request headers (`wk_header` name/value pairs) |
| `wk_call_many(calls, count, results)` | Several calls at once, at most 16 (`wk_call_entry`, `wk_call_result`): each as the same call alone; then `wk_call_result_free` |
| `wk_http_fetch(&req, &resp)`, `wk_http_fetch_all(reqs, count, resps)` | Outbound HTTP, one request or several at once ([below](#outbound-http)); then `wk_http_response_free` |
| `wk_send`, `wk_send_n`, `wk_send_binary`, `wk_broadcast`, `wk_broadcast_n`, `wk_close`, `wk_connections` | WebSockets; a send that returns false has its reason in `wk_error_kind()`: `unknown-connection` (gone) or `backpressure` (the client reads too slowly) |
| `wk_request_body_read(req, &body)`, `wk_request_header(req, "name")` | The request (`req->method`, `req->path`); body reads return false on failure (`wk_error()`, kind `body`). `wk_request_body_read_up_to(req, limit, &body)` reads no further than a byte past the limit (kind `too-large`). The body and each header's value live until the handler returns: copy what you keep longer |
| `wk_reply(status, fmt, ...)`, `wk_reply_copy`, `wk_reply_static` | Responses |
| `wk_get_caller(req)` | Who sent the request, a `wk_caller`: `from` is `WK_FROM_FRONT` (the app's front), `WK_FROM_ACTOR` (another actor: `address`) or `WK_FROM_OUTSIDE` (a client). A client cannot forge it: `if (wk_get_caller(req).from != WK_FROM_FRONT) return wk_reply(403, "forbidden\n");` |
| `wk_host(req)`, `wk_scheme(req)`, `wk_unavailable()` | The request's authority, or `NULL`; `"https"` or `"http"`; and the answer to the call that failed just now: 503 with `Retry-After: 1` when trying again may work, else 500. A client chooses the first two: never decide by them what a request may do |
| `wk_response_header(&r, name, value)` | Adds a header to a response (copied) |
| `wk_fail(msg)` | Fails the current `init` or `alarm` event (an alarm is retried) |
| `wk_env(name)` | The class's configuration value or secret (`deploy --config`, `secrets set`, `serve --env`; last wins; see [`env`](../../docs/reference/api.md#interface-env)), or `NULL`; kept for the instance's life |
| `wk_self_address()` | This actor's `wk_address` (`tenant`, `class_name`, `name`; NUL-terminated, kept for the instance's life) |
| `wk_blobs_put`, `wk_blobs_get`, `wk_blobs_head`, `wk_blobs_delete`, `wk_blobs_list`, `wk_blobs_list_all`, `wk_blobs_open_read`, `wk_blobs_open_write`, `wk_blobs_link_download`, `wk_blobs_link_upload` | [Files](../../docs/files.md); on failure `wk_error_kind()` is `conflict`, `unavailable`, ... |
| `wk_db_client`, `wk_db_query`, `wk_db_exec`, `wk_db_batch`, `wk_db_read`, `wk_db_migrate` | The client of a [database kept by one actor](../../docs/database.md) ([`wasmkeep_db.h`](wasmkeep_db.h)): SQL that another actor runs; a `wk_db_error` says why a request failed |
| `wk_pg_query`, `wk_pg_exec`, `wk_pg_batch`, `wk_pg_begin` (`wk_pg_tx_query`, `wk_pg_tx_exec`, `wk_pg_commit`, `wk_pg_rollback`, `wk_pg_close`) | [PostgreSQL](../../docs/connect-postgres.md) through a connection of the app ([`wasmkeep_connect.h`](wasmkeep_connect.h)); on failure `wk_pg_last_error()` has the SQLSTATE and says if a retry is safe |
| `wk_mysql_query`, `wk_mysql_exec`, `wk_mysql_batch` | [MySQL and MariaDB](../../docs/connect-mysql.md), the same way; `wk_mysql_last_error()` |
| `wk_redis_command`, `wk_redis_pipeline`, `wk_redis_atomic` | [Redis and Valkey](../../docs/connect-redis.md), the same way: a `wk_redis_reply`, a tree of values |
| `wk_nats_publish`, `wk_nats_publish_to_stream`, `wk_nats_request` | [NATS](../../docs/connect-nats.md), the same way; `wk_nats_last_error()` |
| `wk_flush()` | Returns once everything committed so far is durable; false on failure (then `wk_error_kind()`) |
| `wk_delete_self()`, `wk_delete_self_durable()` | Deletes this actor when the event ends, or now, returning once the delete is durable (false on failure) |
| `wk_now_ms()` | |

Text and blobs read back are `wk_bytes` (pointer and length, not
NUL-terminated; print with `"%.*s", (int)b.len, b.ptr`), valid until the rows
or response holding them are freed. The parameter macros use the GNU `##`
extension (clang and GCC); `wk_exec_v` and friends take an array instead.

Body reads cache either the complete body or a failure; they never return
a failed stream's partial bytes, nor a body whose completion the host
reported as failed. The compatibility helper
`wk_request_body(req)` aborts on failure. Use `wk_request_body_read` to
handle stream and allocation errors explicitly.

## Writing a front

A front is an app's stateless component ([ADR 0023](../../docs/adr/0023-the-front.md)):
it gets every request outside `/actor/` and `/_wasmkeep/`, routes, signs users in, and
calls the app's actors as an inside caller, so their classes can be `internal`. It is
`wk_fetch` alone, with [`wasmkeep_front.h`](wasmkeep_front.h):

```c
wk_response wk_fetch(wk_request *req) {
  char user[33];
  if (!signed_in(req, user)) return wk_reply(401, "sign in\n"); /* your own check */
  if (wk_is_websocket(req)) return wk_hand_off("room", "lobby", "/ws");
  wk_call_response r;
  if (!wk_call("todos/alice", "GET", "/", NULL, 0, &r)) return wk_unavailable();
  wk_response out = wk_reply_copy(200, NULL, r.body.ptr, r.body.len);
  wk_call_response_free(&r);
  return out;
}
```

It is built for the front's world: the bindings of
`wit-bindgen c crates/wasmkeep-wit/wit --world front --rename-world actor`, `-DWK_FRONT`,
and `wasmkeep_front.c` with the other files
([`examples/c-todo-front/build.sh`](../../examples/c-todo-front/build.sh)).

| Function | |
| --- | --- |
| `wk_is_websocket(req)`, `wk_hand_off(class_name, name, path)` | A client's WebSocket upgrade, and the answer that opens it on an actor. Check the client and the name first: an `internal` class trusts the path |
| `wk_is_channel_handshake(req)`, `wk_accept_channels(req, paths, n, keep, m)` | A channel socket, which carries several actors, and the answer that accepts it |
| `wk_is_channel(req)` | One channel of it, to `wk_hand_off` or refuse. `wk_is_websocket` is false for it |
| `wk_rooms_serve(req, &rooms, &out)` | Answers a page's three requests to a room (`@wasmkeep/sdk/browser`): you say who may do what ([guide](../../docs/designing-for-hot-actors.md#the-fronts-half)) |
| `wk_room_join(&room, directory, client, after, &out, &err)` | The answer that hands a client to the edge of a big room that has it |

A front has every client of the SDK. Each request gets a new instance, so it has no
storage, alarms or WebSockets of its own: one that uses them does not compile, and the
compiler says why.

## Outbound HTTP

`wk_http_fetch` sends one request and waits for its response;
`wk_http_fetch_all` sends several
[at once](../../docs/languages.md#several-outbound-requests-at-once) and
waits for all of them. Both behave as the Rust SDK's `http::fetch` and
`http::fetch_all` do, and pass the same shared tests.

```c
wk_header accept[] = {{"accept", "application/json"}};
wk_http_request req = {.url = "https://api.example.com/price", .headers = accept, .header_count = 1,
                       .timeout_ms = 2000};
wk_http_response r;
if (wk_http_fetch(&req, &r)) {
  /* r.status, r.body (wk_bytes), wk_http_header(&r, "content-type") */
} else {
  /* r.error, also wk_error() (kind "fetch") */
}
wk_http_response_free(&r);
```

`wk_http_request` fields, all but `url` optional (zero them): `method`
(GET), `headers` and `header_count`, `body` and `body_len` (sent with its
`content-length`), `timeout_ms` (bounds connecting, the first byte and
each gap between bytes; 10 s), `limit` (body bytes kept, the rest dropped
unread and not an error; 16 MiB). A status, 404 or 500 included, is never
an error. There is no response, `ok` false and `error` set, when the
request fails (refused, timed out, an unsupported scheme, the host's
egress rules) and when the body breaks before its end: the error then says
`incomplete body`, and the bytes that came are not returned.

`wk_http_fetch_all(requests, count, out)` fills `out[i]` for
`requests[i]`; one failing does not fail the others. The requests are open
together, so the batch takes about as long as its slowest request; past
the host's 16 open requests per actor, the rest start as earlier ones
finish. Free every result with `wk_http_response_free`. The event waits
meanwhile; waiting does not count against its CPU budget, but does against
its wall-clock limit (30 s by default).

## Key-value and queues

The clients of [ADR 0015](../../docs/adr/0015-kv-and-queues-as-sdk-patterns.md)
for the Rust shard and queue classes ([`examples/jobs`](../../examples/jobs)):
`wk_kv` (`wk_kv_get`, `wk_kv_get_fresh`, `wk_kv_put`, `wk_kv_put_with`,
`wk_kv_compare_and_set`, `wk_kv_delete`, `wk_kv_delete_if`, `wk_kv_list`,
`wk_kv_with_read_cache`), `wk_queue` (`wk_queue_send`,
`wk_queue_send_delayed`, `wk_queue_send_batch`, `wk_queue_lease`,
`wk_queue_ack`, `wk_queue_retry`, `wk_queue_settle`, `wk_queue_get_stats`,
`wk_queue_get_dead_letters`, `wk_queue_get_dead_letters_after`,
`wk_queue_delete_dead_letters`) and `wk_queue_handle_delivery` for push
consumers. Calls return `false` (`wk_kv_get`: `1` found, `0` absent, `-1`)
and fill an optional `wk_kv_error` / `wk_queue_error`; what they return
with memory has a `_free` function.

```c
static const wk_kv store = {.class_name = "kv", .shards = 8};
wk_kv_error err;
uint64_t version;
if (!wk_kv_put(&store, wk_str("user:42"), wk_str("Ada"), &version, &err))
  return wk_reply(502, "%s\n", err.message);
```

The guide is [Key-value and queues](../../docs/kv-and-queues.md#c); the
jobs app is [`examples/c-jobs`](../../examples/c-jobs). `test/run.sh` runs
the native unit tests of the framing, codecs, shard hash, read cache,
workflow status and clients with the host's C compiler.
`test/run-http.sh` tests body and header reads against fake WASI imports,
including broken streams, unavailable bodies, allocation failures and
repeated reads.
It needs `wit-bindgen` to generate the C declarations.

## Scaling patterns

The callers of the aggregation tree
([ADR 0047](../../docs/adr/0047-aggregation-trees-on-the-directory.md)) and
the sharded map ([ADR 0049](../../docs/adr/0049-sharding-on-the-directory.md)),
whose classes are a release's components or Rust (maps), Rust or TypeScript (trees): `wk_directory` (a map's
lookup), `wk_aggregate` (adds, reads, setup, list, stats), `wk_kv_map` (the
key-value calls on a sharded map), `wk_shard_admin` (setup, split, merge,
boundary moves, status and the keeper's policy), `wk_map_operator` (check
and repair after a restore, by the release's `map-operator.wasm`) and
`wk_room` (`wk_room_publish`, `wk_room_history`, `wk_room_history_json`), the
client of a [big room](../../docs/designing-for-hot-actors.md#use-the-reconnecting-room-for-one-ordered-stream). The
wire, routes, retries and errors are the Go SDK's; results that hold
memory have a `_free` function.

```c
static wk_kv_map users;
users = wk_kv_map_client("kv", "users");  /* the route Directory by default */
wk_kv_error err;
uint64_t version;
if (!wk_kv_map_put(&users, wk_str("user:42"), wk_str("Ada"), &version, &err))
  return wk_reply(err.kind == WK_KV_CLOSED ? 503 : 502, "%s\n", err.message);
```

The guide is [Key-value and queues](../../docs/kv-and-queues.md#c). Its
`test/run.sh` runs the shared vector files
([`conformance/patterns`](../../conformance/patterns/README.md)) the
callers use: `directory/point`, `broadcast/unicode`, `aggregate/{client,shape,wire,batch}`
and `shard/{check,client,operator,shape,wire}`. It does not read the
other files (the nodes' apply, flush, send, page, step and policy
decisions), so the policy bounds, routing hints and the listing bounds are hand-written assertions in
`test/patterns_test.c`. The tests run under the address and
undefined-behaviour sanitizers, and a violation of either stops the run.
Where the compiler has no sanitizers, `run.sh` builds without them and says
so, unless `WASMKEEP_C_SANITIZERS=required` (as in CI) is set, which fails
instead. A `wk_kv_map` owns its snapshot route's map: copy it with
`wk_kv_map_copy`, never by assignment.

## Workflows

For [named steps](../../docs/named-steps.md), link [wasmkeep_steps.c](wasmkeep_steps.c).
Call `wk_step_init_handler` in `wk_init`. Pass your handler to `wk_step_handle`.

The client side of [ADR 0019](../../docs/adr/0019-workflows-as-an-sdk-pattern.md)'s
workflows, for a workflow class run by the Rust SDK
([`examples/workflows`](../../examples/workflows)): `wk_workflow`
(`wk_workflow_start`, `wk_workflow_get_status`, `wk_workflow_send_event`,
`wk_workflow_cancel`). Calls return `false` and fill an optional
`wk_workflow_error` (`WK_WORKFLOW_UNKNOWN`, `WK_WORKFLOW_FINISHED`,
`WK_WORKFLOW_CALL`, `WK_WORKFLOW_REFUSED`); a `wk_workflow_status` is freed
with `wk_workflow_status_free`.

```c
static const wk_workflow orders = {.class_name = "orders"};
wk_workflow_status s;
wk_workflow_error err;
if (!wk_workflow_start(&orders, wk_str("order-42"), wk_str("item=book"), &s, &err))
  return wk_reply(502, "%s\n", err.message);
wk_response r = wk_reply(200, "%s\n", wk_workflow_state_name(s.state));
wk_workflow_status_free(&s);
```

The guide is [Workflows](../../docs/workflows.md#c); the jobs app's
order routes use it.

Examples: [counter](../../examples/c-counter), [chat room](../../examples/c-chat-room), [jobs](../../examples/c-jobs), [sharded key-value](../../examples/c-sharded-kv).
For Zig, see the [Zig SDK](../zig), built on this one.

## Tests in which a node dies

[`wasmkeep_test_kit.h`](wasmkeep_test_kit.h) runs your project on a real node and kills the node
before or after a save of an actor that you name: `wk_with_app`, `wk_test_node_dies`,
`wk_test_send_until_answered`, and `wk_every_death`, which tries each. It is for your machine
(Linux, macOS), not for a component: compile `wasmkeep_test_kit.c` with your tests, and leave it
out of your actor. The kit of any other SDK tests an app in C as well. See
[test what a death leaves](../../docs/build/testing.md).

## License

Apache-2.0; see `LICENSE` and `NOTICE`. WasmKeep is alpha.
