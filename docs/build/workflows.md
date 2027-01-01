# Workflows

Run work of several steps that takes minutes or days: reserve stock, wait for an
approval, charge, notify. Each step is retried on its own, and the work goes on
after a restart or the loss of a server.

There are two ways to write one:

| | Write it in | How it looks |
| --- | --- | --- |
| **Replay** (this page) | Rust, TypeScript | One function, from top to bottom |
| [Named steps](named-steps.md) | Rust, Python, Go, C, Zig | A handler for each step, which names the next one |

Any language can [start and follow](#start-and-follow-a-workflow) a workflow.
Each run is one actor.

## Write a workflow

**In Rust:**

```rust
use wasmkeep_sdk::workflow::{Run, Stop};

fn order(wf: &mut Run, input: &[u8]) -> Result<Vec<u8>, Stop> {
    let reservation: String = wf.step_keyed("reserve", |key| stock::reserve(input, key))?;
    wf.sleep("cool-off", 60_000)?;
    if wf.wait_for_event("approved", 86_400_000)?.is_none() {
        return Err(Stop::fail("not approved in time"));
    }
    let _: String = wf.step_keyed("charge", |key| payments::charge(&reservation, key))?;
    Ok(b"shipped".to_vec())
}
```

**In TypeScript:**

```ts
import { env, http, workflow } from "@wasmkeep/sdk";

export default workflow.define(
  (wf, input) => {
    const reservation = wf.step("reserve", (key) => {
      const r = http.fetch(env.get("RESERVE_URL") ?? "", {
        method: "POST",
        headers: { "idempotency-key": key },
      });
      // Any status is a response: throw on failure, so it is retried
      // rather than recorded.
      if (r.status !== 200) throw new Error(`reserve answered ${r.status}`);
      return r.text();
    });
    wf.sleep("cool-off", 60_000);
    if (wf.waitForEvent("approved", 86_400_000) === undefined) {
      throw workflow.fail("not approved in time");
    }
    return `shipped: ${reservation}`;
  },
  // A function, read on each event: module code runs at build time, when
  // the class's configuration is not there yet.
  () => ({ maxAttempts: Number(env.get("ATTEMPTS") ?? 5) }),
);
```

| Call in Rust | In TypeScript | What it does |
| --- | --- | --- |
| `step` | `step` | Runs the work and saves its result |
| `step_keyed` | `step`, with the `key` | The same, with an idempotency key for the service you call |
| `try_step` | `tryStep` | The same, but gives you the error after the last attempt |
| `sleep`, `sleep_until` | `sleep`, `sleepUntil` | Waits, at no cost |
| `wait_for_event` | `waitForEvent` | Waits for an event, or gives nothing after the timeout |

A step that fails is tried 5 times in all, with pauses of 1 second, then 2, 4
and 8. Then the workflow fails.

- In Rust, a step gives a `String`, `Vec<u8>`, `u64`, `i64`, `bool` or `()`, or
  a type that implements `Stored`. In TypeScript, it gives JSON.
- In TypeScript, a run that waits throws a `Stop`. If you catch everything,
  throw it again when `workflow.isStop(e)`.
- Each wait takes the oldest event of its name that came before the timeout. A
  later one stays for the next wait. An event name has no newline and is not
  empty.

### The two rules

**1. The same steps in the same order, every time.** The function runs from the
top each time the workflow moves on, and saved steps give their saved result.
Put everything that can change inside a step: the time, random numbers, reads
and HTTP calls. Otherwise the workflow fails with "the code changed the order of
its steps", or goes on with the saved result of other work. When you deploy new
code, only add steps after those that running workflows have reached.

**2. A step can run more than once.** A server can die after the work and before
the result is saved. Use the step's key, and a service that honours it. See
[calling outside APIs](apis-outside.md).

## Deploy the class

In TypeScript, the example above is the whole class. In Rust:

```rust
use wasmkeep_sdk::workflow::{self, Config};

struct Orders;

impl wasmkeep_sdk::Actor for Orders {
    fn on_init() -> Result<(), String> {
        workflow::store::init().map_err(|e| e.to_string())
    }
    fn on_alarm() -> Result<(), String> {
        workflow::store::on_alarm(&Config::new(), order);
        Ok(())
    }
}

impl wasmkeep_sdk::http::Guest for Orders {
    fn handle(r: wasmkeep_sdk::http::IncomingRequest, o: wasmkeep_sdk::http::ResponseOutparam) {
        workflow::store::handle(&Config::new(), r, o)
    }
}

wasmkeep_sdk::export!(Orders);
```

Use a class only for its workflow, and give it `access = "internal"`
(`--access orders=internal`). `Config` sets the attempts, the pauses, and how
long a finished run is kept: 7 days by default (`retention_ms`).

To try a client without a Rust toolchain, take the built example from a release:

```bash
# $v: the version of your wasmkeep binary
c=wasmkeep-components-$v
curl -fsSL "https://github.com/WasmKeep/wasmkeep/releases/download/v$v/$c.tar.gz" |
  tar xz --strip-components=1 "$c/workflows-orders.wasm" "$c/workflows-ledger.wasm"
wasmkeep serve --actor orders=workflows-orders.wasm --actor ledger=workflows-ledger.wasm \
  --actor app=your-app.wasm --access orders=internal
```

Examples: [Rust](../../examples/workflows),
[TypeScript](../../examples/ts-workflows).

## Start and follow a workflow

From any other actor:

```rust
use wasmkeep_sdk::workflow::Client;

let orders = Client::new("orders");
orders.start("order-42", b"item=book")?;     // idempotent while kept
let status = orders.status("order-42")?;     // state, wake time, output or error
orders.send_event("order-42", "approved", b"")?;
orders.cancel("order-42")?;
```

- **`start`** returns at once; the work runs after. A second start with the same
  ID returns the status of the first, **without comparing the inputs**. If your
  users choose the IDs, check that the ID belongs to the same order.
- **`status`** is running, waiting, completed with an output, failed with an
  error, or cancelled.
- **`cancel`** stops it now. A step that is running finishes first. It does not
  undo what was done.
- **After the retention,** the run deletes itself. A start with its ID is then a
  new run, with new keys.

| Error | Meaning |
| --- | --- |
| `unknown` | No such run: never started, or no longer kept |
| `finished` | An event for a finished run |
| `call` | No clear answer. It may have been recorded. Ask for the `status`, or start again with the same ID |
| `refused` | Any other answer, with its status |

In TypeScript, `new workflow.Client("orders")` has `start`, `status`,
`sendEvent` and `cancel`. The other languages follow. Their jobs examples show
it in a whole app.

### Go

```go
import (
	"errors"

	"github.com/wasmkeep/wasmkeep/sdks/go/wasmkeep"
	"github.com/wasmkeep/wasmkeep/sdks/go/workflow"
)

orders := workflow.New("orders", wasmkeep.Caller)
status, err := orders.Start("order-42", []byte("item=book")) // *workflow.Status
status, err = orders.Status("order-42")                    // State, WakeAt, WaitingFor, Output, Error, Positions
err = orders.SendEvent("order-42", "approved", nil)
if errors.Is(err, workflow.ErrFinished) { /* takes no more events */ }
status, err = orders.Cancel("order-42")
if errors.Is(err, workflow.ErrUnknown) { /* never started, or past its retention */ }
```

`WakeAt` is 0, `Output` nil and `Error` empty when there is none.
[Example](../../examples/go-jobs).

### Python

```python
from wasmkeep import Actor, workflow

orders = workflow.Client("orders")


class App(Actor):
    def fetch(self, req):
        orders.start("order-42", "item=book")            # a Status; idempotent while kept
        orders.send_event("order-42", "approved", b"")
        try:
            status = orders.status("order-42")
        except workflow.WorkflowError as e:
            if e.kind == "unknown":                      # never started, or past its retention
                return "no such order\n"
            raise
        if status.state == "completed":
            return status.output                         # bytes
        return f"{status.state}, waiting for {status.waiting_for}\n"
```

[Example](../../examples/py-jobs).

### C

Compile `wasmkeep_workflow.c` with the other SDK files.

```c
static const wk_workflow orders = {.class_name = "orders"};  /* or wk_workflow_client("orders") */

wk_workflow_status s;
wk_workflow_error err;
if (!wk_workflow_start(&orders, wk_str("order-42"), wk_str("item=book"), &s, &err))
  return wk_reply(502, "%s\n", err.message);
wk_workflow_status_free(&s);
if (wk_workflow_get_status(&orders, wk_str("order-42"), &s, &err)) {
  /* s.state (WK_WORKFLOW_WAITING, ...), s.wake_at (0: none), s.waiting_for[0 .. s.waiting_count),
   * s.has_output and s.output, s.error (len 0: none), s.positions */
  wk_workflow_status_free(&s);
}
wk_workflow_send_event(&orders, wk_str("order-42"), wk_str("approved"), wk_str(""), &err);
wk_workflow_cancel(&orders, wk_str("order-42"), NULL, &err);  /* NULL: the status is not wanted */
```

A call returns `false` on failure. Free each status.
[Example](../../examples/c-jobs).

### Zig

```zig
const orders = wk.workflow.Client.init("orders");   // a comptime constant is fine

fn example() !void {
    var status = try orders.start("order-42", "item=book");
    defer status.deinit();
    // status.state (.running, .waiting, ...), status.wake_at (?u64),
    // status.waitingCount() / waitingFor(i), status.output (?[]const u8),
    // status.failure (?[]const u8), status.positions
    try orders.sendEvent("order-42", "approved", "");
    var cancelled = try orders.cancel("order-42");
    cancelled.deinit();
}
```

After an error, read `wk.workflow.lastError()` and `lastStatus()`.
[Example](../../examples/zig-jobs).

### D

```d
__gshared orders = workflowClient("orders");

bool example() {
    WorkflowStatus s;
    if (!orders.start("order-42", "item=book", s)) return false;
    // stateName(s.state) ("running", "waiting", ...), s.wakeAt (0: none),
    // s.waitingFor, s.hasOutput and s.output, s.error, s.positions
    if (!orders.sendEvent("order-42", "approved")) return false;
    return orders.cancel("order-42", s);
}
```

After `false`, read `lastErrorKind()` and `lastError()`.
[Example](../../examples/d-jobs).

### MoonBit

```moonbit
///|
let orders : @wasmkeep.WorkflowClient = @wasmkeep.WorkflowClient::new("orders")

///|
fn example() -> Unit raise {
  let s = orders.start("order-42", b"item=book")
  // s.state (Running, Waiting, ...; s.state.name()), s.wake_at (UInt64?),
  // s.waiting_for, s.output (Bytes?), s.error (String?), s.positions
  ignore(s)
  orders.send_event("order-42", "approved")
  orders.cancel("order-42") |> ignore
}
```

Errors are raised as `ClientError`: `Unknown`, `Finished`, `CallFailed` or
`Refused`. [Example](../../examples/moonbit-jobs).

## What is guaranteed

- **What `status` reports is durable:** a start, a step's result, a wait, an
  event, the end. In a cluster, it survives the loss of any server.
- **A workflow never stays stuck.** An alarm brings it back after a crash. If
  its function keeps crashing outside a step, it fails after twice its attempts,
  and at least three.
- **Two runs of one workflow never overlap.**
- **When a server dies,** the workflow goes on elsewhere after [about 15
  seconds](../operate/failover-and-scaling.md).

## Limits

- **A step must fit in one event:** less than 30 seconds, and 50 ms of CPU less
  what the replay used. For longer work, start it elsewhere and wait for an
  event.
- **The input** is 16,776,960 bytes at most, and shares its row with the output
  or the error.
- **Keep large data out of the workflow.** Store it, and pass its key. In
  TypeScript on QuickJS, an input of 256 KiB sent as a request body used up the
  CPU of the event, and the workflow failed. One of 64 KiB worked. You can also
  raise `--cpu-budget-ms`, or use StarlingMonkey.
- **A long history costs CPU and memory** at each move, as all of it is read
  again. Rust took 7.53 ms for 5,000 steps [in one
  measurement](../about/measurements.md#workflow-replay-against-recorded-steps),
  with an older way to read it.
- **There is no list of workflows.** Keep the IDs in a [key-value
  store](kv-and-queues.md) if you need one.

[ADR 0019](../adr/0019-workflows-as-an-sdk-pattern.md) explains the design.
