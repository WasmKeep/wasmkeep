# WasmKeep actors in Go

Write [WasmKeep](../../README.md) actors in Go, built with TinyGo's
`wasip2` target or with standard Go through componentize-go
([below](#standard-go)): the same source builds with either. The
`wasmkeep` package wraps the whole host API (storage,
alarms, calls between actors, WebSockets, configuration, outbound HTTP);
the `kv`, `queue` and `workflow` packages are the clients of WasmKeep's
[key-value and queues](../../docs/kv-and-queues.md#go) and
[durable workflows](../../docs/workflows.md#go).

```go
package main

import (
	"strconv"

	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
)

func init() {
	wasmkeep.Serve(wasmkeep.Actor{
		// Once per deployed version, before any other event: create tables here.
		Init: func() error {
			_, err := wasmkeep.Exec("CREATE TABLE IF NOT EXISTS hits (at INTEGER NOT NULL)")
			return err
		},
		// One request at a time, in arrival order: no locks needed.
		Fetch: func(req *wasmkeep.Request) wasmkeep.Response {
			if _, err := wasmkeep.Exec("INSERT INTO hits (at) VALUES (?)", wasmkeep.NowMs()); err != nil {
				return wasmkeep.Text(500, err.Error()+"\n")
			}
			n, _ := wasmkeep.QueryInt("SELECT count(*) FROM hits")
			return wasmkeep.Text(200, strconv.FormatInt(n, 10)+" hits on "+req.Path+"\n")
		},
		// WebSockets: set only the hooks you need.
		Message: func(conn uint64, data []byte, binary bool) {
			if !binary {
				wasmkeep.Broadcast(string(data))
			}
		},
	})
}

func main() {}
```

Save it as `main.go` in a new directory, add the module, build it with
TinyGo against the WIT the module ships (`wit/`), and serve it (see also
[`examples/go-counter/build.sh`](../../examples/go-counter/build.sh)):

```bash
go mod init hits
go get github.com/wasmkeep/wasmkeep/sdks/go@v0.29.0
go mod tidy   # records the module's dependencies
SDK=$(go list -m -f '{{.Dir}}' github.com/wasmkeep/wasmkeep/sdks/go)
tinygo build -target=wasip2 -no-debug -opt=2 \
  --wit-package "$SDK/wit" --wit-world actor-tinygo -o actor.wasm .
wasmkeep serve --actor hits=actor.wasm
```

The module needs Go 1.27.1 or newer and TinyGo 0.45 or newer (with Go
1.27), what CI builds with: the bindings use `runtime.Pinner`, which TinyGo
added in 0.45.
Nothing else is needed: the bindings `wit-bindgen go` generates are
committed in `internal/gen`, on a patched copy of their runtime support
([internal/wit](internal/wit/README.md): upstream's does not build with
TinyGo). The `actor-tinygo` world is the actor world
plus the `wasi:filesystem` imports TinyGo's runtime makes whether or not a
program uses them (the host provides them inert: no directories).

**A deep call on TinyGo.** A handler runs on a stack of 64 KB, which TinyGo
checks only when the handler ends. A recursion that goes past it damages the
actor's memory first and fails after ("stack overflow", a 500), so what the
handler wrote to the database meanwhile may be wrong. Bound your recursions,
or give the stack more with `-stack-size=256KB`. Large local arrays are not
concerned (TinyGo keeps them on the heap), nor is standard Go, whose stacks
grow.

## Standard Go

The same app builds with standard Go (not TinyGo) through
[componentize-go](https://github.com/bytecodealliance/componentize-go)
0.5.4, in the app's directory:

```bash
go install github.com/bytecodealliance/componentize-go@v0.5.4
componentize-go build -o actor.wasm   # Go 1.27.1 or newer on PATH
wasmkeep serve --actor hits=actor.wasm
```

A build constraint (`wasip1 && !tinygo`) makes the `wasmkeep` package
wrap componentize-go's bindings instead of TinyGo's: the API is the same,
and so are the `kv`, `queue` and `workflow` clients. The bindings are
committed in `internal/stdgen`, and the module's `componentize-go.toml`
names the world and its WIT, so the command needs no other option. In a
git checkout, add `GOFLAGS=-buildvcs=false`. Installed with `go install`,
componentize-go downloads its own binary from its GitHub release into the
user's cache directory on first use, without checking it;
`scripts/install-standard-go.sh DIR` in the repository installs Go and that
binary checked by SHA-256 instead, as CI does. A released Go builds the
actor world: componentize-go asks for a patched Go only for worlds with
component-model async (WASI 0.3). This path is Supported, by exception
until 2027-03-10, when its nightly CI reaches the 90 days the policy asks
for. The component is about 2.7 MB, most of it Go's runtime
([standard Go](../../docs/languages.md#standard-go-through-componentize-go)).

## Install

Add the module to an app at the version of the WasmKeep release it runs
on, as above (`go get github.com/wasmkeep/wasmkeep/sdks/go@v0.29.0`, then
`go mod tidy` once the app imports a package).

The module carries the same version number as the server (in the
repository, the module's own tag is `sdks/go/v<version>`).

The examples in this repository reference the checkout with a `replace`
directive instead:

```text
require github.com/wasmkeep/wasmkeep/sdks/go v0.0.0
replace github.com/wasmkeep/wasmkeep/sdks/go => ../../sdks/go
```

Outside the repository (an example copied elsewhere, for instance), delete
both lines and run the two commands above. `go get` writes the `require`
line at the release's version; it fails while the line still names
`v0.0.0`, which is not a published version.

## API

| | |
| --- | --- |
| Hooks | `wasmkeep.Serve(wasmkeep.Actor{...})` from an `init` function: `Init`, `Fetch`, `Alarm`, `Open` (return an error to refuse), `Message`, `Close`; each is optional. Without `Open`, connections are accepted when `Message` is set. An error from `Init` or `Alarm` fails the event (an alarm is retried) |
| `Exec(sql, params...)`, `ExecDurable(sql, params...)` | Rows changed, or a `*SQLError` (`Kind`, `Message`). Parameters are `nil`, `bool`, integers, floats, `string`, `[]byte` |
| `Query(sql, params...)` | `*Rows`: `Columns`, `Values` (`nil`, `int64`, `float64`, `string`, `[]byte`), `Len()`, `Get`, `Int`, `Float`, `String`, `Bytes`, `IsNull`, `Column(name)` |
| `QueryInt(sql, params...)` | First column of the first row |
| `SetAlarm(ms)`, `GetAlarm()`, `ClearAlarm()` | The actor's single alarm, ms since the Unix epoch |
| `CallMany([]ActorCall)` | Several calls at once, at most 16: a `CallResult` (`Response`, `Err`) for each, in order |
| `Call(address, CallRequest{...})` | Calls another actor (`class/name`); a `Response`, or a `*call.Error` when there was no answer |
| `Actors` | The `call.Actors` that calls several at once, which `kv.NewMap` and `room.Client.WithActors` take |
| `Caller` | The `call.Caller` the `kv`, `queue`, `db`, `workflow`, `directory` and `shard` clients take |
| `HeaderCaller` | The `call.HeaderCaller` the `aggregate` client takes: `Caller` with the answer's headers |
| `Send`, `SendBinary`, `Broadcast`, `BroadcastBinary`, `Close`, `Connections` | WebSockets; `Send` returns a `*SendError` (`unknown-connection`, `backpressure`) |
| `Request` | `Method`, `Path` (with the query), `Headers`; `Header(name)`, `LookupHeader`, `Body()`, `Text()`, `ReadBody()`, and `ReadBodyUpTo(limit)`, which reads no further than a byte past the limit (`ErrBodyTooLarge`) |
| `req.Caller()` | Who sent the request: `FromFront` (the app's front), `FromActor` (another actor, with its `Address`) or `FromOutside` (a client). A client cannot forge it: `if from, _ := req.Caller(); from != wasmkeep.FromFront { return wasmkeep.Text(403, "forbidden\n") }` |
| `req.Host()`, `req.Scheme()`, `Unavailable(err)` | The request's authority, or `""`; `"https"` or `"http"`; and the answer to a call that failed: 503 with `Retry-After: 1` when trying again may work, else 500. A client chooses the first two: never decide by them what a request may do |
| `Text(status, body)`, `Bytes(status, type, body)`, `JSON(status, json)`, `Response{...}` | Responses; `.WithHeader(name, value)` adds one |
| `Fetch(url, FetchOptions{...})` | Outbound HTTP, synchronous: `Method`, `Headers`, `Body`, `Timeout`, `Limit`; a `*Fetched` (`Status`, `Headers`, `Body`) |
| `FetchAll([]FetchRequest{{URL: url, Options: FetchOptions{...}}, ...})` | Several outbound requests at once, waited for together: one `FetchResult` (`Fetched`, `Err`) per request, in input order ([below](#several-outbound-requests-at-once)) |
| `Env(name)` | The class's configuration value or secret (`deploy --config`, `secrets set`, `serve --env`; last wins), and whether it is set |
| `SelfAddress()` | This actor's `Address` (`Tenant`, `Class`, `Name`) |
| `blobs` (package `sdks/go/blobs`) | [Files](../../docs/files.md): `Put` (`ContentType`, `IfAbsent`, `IfMatch`), `Get`, `Head`, `Delete`, `List`, `ListAll`, `OpenRead`, `OpenWrite`, `LinkDownload`, `LinkUpload`; a `*blobs.Error`, or `errors.Is(err, blobs.ErrConflict)` |
| `pg` (package `sdks/go/pg`) | [PostgreSQL](../../docs/connect-postgres.md) through a connection of the app: `Query`, `Exec`, `Batch`, `Begin` (a `*Transaction`), each with a `...With(Options)`; a `*pg.Error` with `SQLState`, `UnknownOutcome` and `SafeToRetry()` |
| `mysql` (package `sdks/go/mysql`) | [MySQL and MariaDB](../../docs/connect-mysql.md), the same way: `Query`, `Exec` (a `Changed`, with the `AUTO_INCREMENT` value), `Batch`; a `*mysql.Error` with `Code` |
| `redis` (package `sdks/go/redis`) | [Redis and Valkey](../../docs/connect-redis.md), the same way: `Command`, `Pipeline`, `Atomic`, `Text`; a `*redis.Error` |
| `nats` (package `sdks/go/nats`) | [NATS](../../docs/connect-nats.md), the same way: `Publish`, `PublishToStream`, `Request`; a `*nats.Error` |
| `Flush()` | Returns once everything committed so far is durable, or a `*SQLError` |
| `DeleteSelf()`, `DeleteSelfDurable()` | Deletes this actor when the event ends, or now, returning once the delete is durable (a `*SQLError` if not) |
| `NowMs()` | |

Body reads cache either the complete body or a failure; they never return
part of a body, whether its stream broke off or the host reported its
completion as failed. `ReadBody()` returns `nil` and the error; `Body()`
and `Text()` panic on failure, so use `ReadBody()` to answer it yourself
(a 400, say).

A panic in a hook traps the instance: the event fails, as an error does.
The full documentation is in the package comments (`go doc ./wasmkeep`).

## Writing a front

A front is an app's stateless component
([ADR 0023](../../docs/adr/0023-the-front.md)): it gets every request outside
`/actor/` and `/_wasmkeep/`, routes, signs users in, and calls the app's actors as an
inside caller, so their classes can be `internal`. It is `ServeFront` in the place of
`Serve`, and is built for the front's world:

```go
func init() {
	wasmkeep.ServeFront(wasmkeep.Front{Fetch: func(req *wasmkeep.Request) wasmkeep.Response {
		user := signedIn(req) // your own check
		if user == "" {
			return wasmkeep.Text(401, "sign in\n")
		}
		if req.IsWebSocket() {
			return wasmkeep.HandOff("room", "lobby", "/ws?user="+user)
		}
		r, err := wasmkeep.Call("todos/"+user, wasmkeep.CallRequest{Path: "/"})
		if err != nil {
			return wasmkeep.Unavailable(err)
		}
		return wasmkeep.Text(200, string(r.Body))
	}})
}
```

```bash
SDK=$(go list -m -f '{{.Dir}}' github.com/wasmkeep/wasmkeep/sdks/go)
tinygo build -target=wasip2 -no-debug -opt=2 --wit-package "$SDK/wit" --wit-world front-tinygo -o front.wasm .
# or with standard Go
componentize-go -d "$SDK/wit" -w wasmkeep:actor/front@0.2.0 --ignore-toml-files build -o front.wasm
wasmkeep serve front.wasm --actor todos=todos.wasm --front-env front.env
```

| Function | |
| --- | --- |
| `req.IsWebSocket()`, `HandOff(class, name, path)` | A client's WebSocket upgrade, and the answer that opens it on an actor. Check the client and the name first: an `internal` class trusts the path |
| `req.IsChannelHandshake()`, `AcceptChannels(req, paths, keep)` | A channel socket, which carries several actors, and the answer that accepts it |
| `req.IsChannel()` | One channel of it, to `HandOff` or refuse. `IsWebSocket` is false for it |
| `room.Serve(req, room.Rooms{...})` | Answers a page's three requests to a room (`@wasmkeep/sdk/browser`): you say who may do what ([guide](../../docs/designing-for-hot-actors.md#the-fronts-half)) |
| `room.Client.Join(directory, client, after)` | The `Edge` of a big room that has a client, for `HandOff` |

A front has every client of the module, `Fetch`, `Env` and what reads a request. Each
request gets a new instance, so it has no database, alarm or WebSockets of its own:
a front that calls `Exec`, `SetAlarm` or `Send` does not build.
[`examples/go-todo-front`](../../examples/go-todo-front) is a whole one.

## Several outbound requests at once

`Fetch` waits for its answer, and goroutines do not change that: on
TinyGo they share one thread, which a waiting request blocks, so four
goroutines fetching run one after the other. `FetchAll` sends a batch at
once and waits for all of it:

```go
results := wasmkeep.FetchAll([]wasmkeep.FetchRequest{
	{URL: "https://a.example/price"},
	{URL: "https://b.example/price", Options: wasmkeep.FetchOptions{Timeout: 2 * time.Second}},
})
for _, r := range results {
	if r.Err != nil {
		// why it failed
		continue
	}
	// r.Fetched.Status, r.Fetched.Body
}
```

Each result is what `Fetch` would return, in input order; one failure
does not fail the others. The requests are open together, their
responses and bodies read as they come, so the batch takes about as long
as its slowest request. Request bodies are written one after the other.
The host lets an actor have 16 requests open at once: past 16, the rest
start as earlier ones finish.

## Key-value, queues and workflows

For [named steps](../../docs/named-steps.md), use `workflow.InitHandler`
and `workflow.Handle`. Both compilers use the [same example](../../examples/go-order-steps).

| Package | |
| --- | --- |
| `call` | `call.Caller`, the function the clients send requests through, and `call.Failure`, which words a failed call as the other SDKs do |
| `kv` | `kv.New(class, shards, caller)`: `Get`, `GetFresh`, `Put`, `PutWith`, `CompareAndSet`, `Delete`, `DeleteIf`, `List`, `ListAfter`, `WithReadCache`; `ShardFor`, `ShardName` |
| `queue` | `queue.New(address, caller)`: `Send`, `SendDelayed`, `SendBatch`, `Lease`, `Ack`, `Retry`, `RetryAfter`, `Settle`, `Stats`, `DeadLetters`, `DeadLettersAfter`, `DeleteDeadLetters`; `IsDelivery`, `CallerFrom`, `HandleDelivery` for push consumers |
| `db` | `db.New(address, caller)`, the client of a [database kept by one actor](../../docs/database.md): `Query`, `Exec`, `Batch`, `Read`; `QueryStmt`, `ExecStmt`; `Migrations`, `Migrate` |
| `workflow` | `workflow.New(class, caller)`: `Start`, `Status`, `SendEvent`, `Cancel`; `workflow.Status`, `workflow.State` |

They speak `/wasmkeep-kv/v1`, `/wasmkeep-queue/v1` and
`/wasmkeep-workflow/v1` byte for byte like the Rust and TypeScript SDKs, so
callers in every language share the same shards and queues; the shard,
queue and workflow classes stay the Rust components from
[`examples/jobs`](../../examples/jobs) and
[`examples/workflows`](../../examples/workflows).

```go
var store = kv.New("kv", 8, wasmkeep.Caller).WithReadCache(60_000)
var jobs = queue.New("queue/jobs", wasmkeep.Caller)
var orders = workflow.New("orders", wasmkeep.Caller)
```

They import no bindings themselves: any `call.Caller` works, which is how
their tests run on the host against a fake one.

## Aggregation trees and sharded maps

The callers of the scaling patterns (ADR 0047, ADR 0049). The
classes are a release's components or Rust (maps), Rust or TypeScript (trees); these speak their frozen `v1` wire,
and their tests read the shared vectors in
[`conformance/patterns`](../../conformance/patterns/README.md).

| Package | |
| --- | --- |
| `directory` | `directory.Point(key)`; `directory.New(address, caller)`: `Lookup`, `Entries`; `Map.Lookup` |
| `aggregate` | `aggregate.New(tree, headerCaller)`: `Add`, `AddDurable`, `Read`, `List`, `Setup`, `Stats`; routes `Leaves(n)`, `Snapshot(map)`, `Directory()`. An add the leaf never ran (its queue full, `429`, or `503` without `x-wasmkeep-outcome: unknown`) goes to the next leaf once; nothing else is resent |
| `kv` | `kv.NewMap(class, map, wasmkeep.Actors)`: `Get`, `Put`, `PutWith`, `CompareAndSet`, `Delete`, `DeleteIf`, `List`, `ListAfter`; `Route`, `RetryFor`. A shard's refusal is followed (the hint once, then the map) for `RetryFor`, then `kv.ErrClosed`; a failed call is never resent |
| `shard` | `shard.NewAdmin(class, map, caller)`: `Setup`, `Split`, `Merge`, `MoveBoundary`, `Summary`, `Source`, `Sizes`, `Status`, `Cancel`; `shard.NewOperator(class, map, caller)`: `Check`, `Repair`, `ClearAside`; routes `Shape(n)`, `Snapshot(map)`, `Directory()` |
| `room` | `room.New(address, caller)`: `Publish`, `History`, `HistoryJSON`: the client of a [big room](../../docs/designing-for-hot-actors.md#use-the-reconnecting-room-for-one-ordered-stream) |

See [examples/go-page-views](../../examples/go-page-views).

## Tests in which a node dies

The package `testkit` runs your project on a real node, in `go test`, and kills the node before
or after a save of an actor that you name: `Start`, `NodeDies`, `SendUntilAnswered`, and
`EveryDeath`, which tries each. It is for your machine, not for a component. See
[test what a death leaves](https://github.com/WasmKeep/wasmkeep/blob/main/docs/build/testing.md).

## Examples and tests

- [`examples/go-counter`](../../examples/go-counter): the counter.
- [`examples/go-chat-room`](../../examples/go-chat-room): the chat room.
- [`examples/go-jobs`](../../examples/go-jobs): the jobs app, over the
  key-value, queue and workflow clients.
- [`examples/go-page-views`](../../examples/go-page-views): a hit counter
  over an aggregation tree.
- [`examples/go-std-counter`](../../examples/go-std-counter),
  [`go-std-chat-room`](../../examples/go-std-chat-room) and
  [`go-std-jobs`](../../examples/go-std-jobs): the same three sources,
  built with standard Go.

They pass the same black-box tests as the Rust examples
(`crates/wasmkeep-server/tests/languages.rs`, `chat.rs`, `jobs_langs.rs`,
`workflows_langs.rs`), and `fetch_langs.rs` checks `Fetch` and
`FetchAll` against the Rust SDK's `http::fetch` and `http::fetch_all`.

```bash
go test ./...   # value conversion, rows, requests, URLs; the clients' golden bytes, shard choices and read cache
go vet $(go list ./... | grep -v /internal/gen/)
go vet -unsafeptr=false ./internal/gen/...   # generated: reads the host's pointers out of memory
GOOS=wasip1 GOARCH=wasm go vet ./wasmkeep   # the standard-Go side
./scripts/generate.sh   # regenerate internal/gen, internal/stdgen and wit after a change to crates/wasmkeep-wit (CI checks they match)
```

`scripts/generate.sh` needs componentize-go v0.5.4, whose `wit-bindgen go`
writes both sets of bindings.

The `wasmkeep` package keeps to packages TinyGo handles well (no `fmt` or
reflection). The module's one dependency is the runtime package of
the generated bindings, `go.bytecodealliance.org/pkg` (standard Go's, which
needs Go 1.27.1); TinyGo builds use the patched copy in `internal/wit`.

## License

Apache-2.0; see `LICENSE` and `NOTICE`. WasmKeep is alpha.
