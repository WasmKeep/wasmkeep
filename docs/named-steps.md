# Workflows with named steps

An order can reserve stock, pause, wait for approval and charge a card.
Each handler returns a result and tells the engine where to resume.
After a restart the engine reads that decision from SQLite.
Write the handler in Rust, Python, Go, C or Zig. The same engine
runs them all. TypeScript keeps its [own workflows](workflows.md#typescript).
Its client can also start and follow a named run.

**A handler may run twice.** Both calls have the same key. Pass
`Step::key` to the provider as its idempotency key. The provider must
apply the effect once and return the same answer on each retry. It must
reject the same key with different work. Keep the key for as long as the
work can come back. A lost reply can leave a real payment behind, even
if the run later fails or is cancelled.

## Deploy the engine and a handler

Use `workflow.wasm` from `wasmkeep-components-<version>.tar.gz`, a file of the
[release](https://github.com/WasmKeep/wasmkeep/releases) that matches your node.
Verify the archive against the signed `SHA256SUMS`. The licenses are in it. The components
`workflows-orders.wasm` and `workflows-ledger.wasm` serve the replay example.

To build from source, run these commands from the repository root.
Choose one handler. Each build script writes `order_steps.wasm`
in its own directory. Cargo writes it under `target/wasm32-wasip2/release`.

```sh
(cd examples/patterns/workflow && cargo build --release --locked --target wasm32-wasip2)
(cd examples/order-steps && cargo build --release --locked --target wasm32-wasip2)
examples/py-order-steps/build.sh
examples/go-order-steps/build.sh
examples/go-std-order-steps/build.sh
examples/c-order-steps/build.sh
examples/zig-order-steps/build.sh
```

Put the engine and your chosen handler beside the app's
[project file](project-file.md). Add these two classes to the app.
Keep the engine and handler private. Leave idle expiry off for both.

```toml
[classes.orders]
component = "workflow.wasm"
config = "orders.env"
access = "internal"

[classes.order-steps]
component = "order_steps.wasm"
access = "internal"
requires = ["PROVIDER_URL"]
```

Copy [orders.env](../examples/order-steps/orders.env) beside the file.
Set `PROVIDER_URL` for the handler. Allow outbound requests to that
test payment service. It must accept a POST with an `Idempotency-Key`
header and return a short receipt with status 200.
Use `wasmkeep dev` to try the [example routes](../examples/order-steps/README.md#try-an-order).
The example app has no authentication. Protect those routes before
deploying your own app. Deploy all three classes together with
`wasmkeep deploy --bucket s3://my-bucket/prod`.

| Engine setting | Example | Meaning |
| --- | --- | --- |
| `CALLER` | `app` | Only this class can use the client routes. Use `front` for the app's front. |
| `HANDLER` | `order-steps` | Class that does the work |
| `DEFINITION` | `v1` | Version the handler dispatches on |
| `FIRST` | `reserve` | Initial step |
| `RETENTION_MS` | `604800000` | Time to keep a finished run. At least 60 seconds. Defaults to seven days. |

Only retention is optional. Start pins the handler class, definition,
first step and retention. Access checks always use the current caller
setting. Keep old definitions and their input formats available until
those runs finish. Keep the handler class available through cleanup.

Use a fresh class for each role. An order named `one` uses `orders/one`
and `order-steps/one`. Only the matching engine actor can call that
handler. The handler cannot call its waiting engine back.
Leave existing [replay workflows](workflows.md) on their own classes.
The new components refuse a database with the replay tables.

## Start, wait and cancel

Use the existing [workflow client](workflows.md#starting-and-following-instances).
Each linked app uses all four operations. Give the client the class
`orders` and use the same order ID for each operation.

| Client example | Start | Send approval | Read | Cancel | How results are returned |
| --- | --- | --- | --- | --- | --- |
| [Rust](../examples/workflows/app/src/lib.rs) | `start` | `send_event` | `status` | `cancel` | `Result` with a typed error |
| [Python](../examples/py-jobs/app.py) | `start` | `send_event` | `status` | `cancel` | `Status` or a `WorkflowError` exception. Text inputs become UTF-8. |
| [Go](../examples/go-jobs/main.go), both compilers | `Start` | `SendEvent` | `Status` | `Cancel` | Pass `wasmkeep.Caller` to `workflow.New`. Check the returned error. |
| [C](../examples/c-jobs/jobs.c) | `wk_workflow_start` | `wk_workflow_send_event` | `wk_workflow_get_status` | `wk_workflow_cancel` | Check the boolean and optional error. Call `wk_workflow_status_free` for each status. |
| [Zig](../examples/zig-jobs/jobs.zig) | `start` | `sendEvent` | `status` | `cancel` | Use `try` and `defer status.deinit()`. Read `lastError()` on failure. |

Start, status and cancel return the current status. Sending an event
only acknowledges delivery. The example sends `approved` with an empty
payload and then reads status. A missing run maps to unknown. An event
after completion maps to finished. Other refusals include the HTTP status.
C and Zig keep up to 400 bytes of the refusal text.

The routes under `wasmkeep-workflow/v1` and the status bytes are the same.
Here `positions` counts settled handler calls. A loop can use the same
name again. Each position has a new key.

- A start saves the input and arms the alarm. Another start while the
  run exists returns its status. Only an alarm calls a handler.
- A sleep or wait starts when the engine processes the reply. The
  engine stores the absolute deadline in milliseconds. An early alarm
  leaves that deadline in place.
- A wait takes the oldest matching event received **before** the
  deadline. An event can arrive before its wait. An event received at
  the deadline is late and stays for a later wait, even if the alarm
  itself runs late. Receipt time is when the engine handles the event.
  Sending the same event twice queues two copies. The first wait
  consumes one. A later wait for the same name can take the other.
- A cancel queues behind a running call. If the answer commits first,
  its result stays saved. A final answer wins. Otherwise cancellation
  stops the remaining steps when it reaches the mailbox. It cannot
  undo an outside effect.
- Completion, failure and cancellation start retention. The alarm first
  asks the handler to delete its dedicated database. Then the engine
  deletes itself. Each delete is durable. A failed cleanup leaves the
  name occupied and the alarm retries. Once deleted, status returns
  `404`. A new start gets a fresh random run ID and fresh keys.
  Events and cancellations carry no run ID. They act on the current
  run under that name. Wait for old requests to expire before reuse.

## Write a handler

Initialize the reply log when the actor starts. Pass the engine class
and your function to the handler helper. Match both definition and name.
An unknown pair gets `404`. See the [API table](reference/api.md#named-steps).

Choose one answer. `next` saves a result and continues. `sleep` adds a
delay. `wait` adds an event name and a timeout. Times are in milliseconds.
`done` returns the final output. `retry` can name a step to run when the
attempts run out. `fail` saves a permanent error. A timeout and an empty
event are different signals.

Use plain SQL inside the function. The helper owns the transaction.
It saves local writes with the key, request and full reply. It rolls
back on retry, missing work or an error. A duplicate of saved work
gets the saved reply. Different work under a saved key gets
`409` with `same key with different work`.
These rules cover local writes. Outside effects depend on the provider.

A Python exception, a Go panic, a Rust error or panic, or a Zig error
requests a retry with its text. Set `pub const panic = wk.workflow.panic;`
in the Zig root to pass panic text too. C has no exceptions. Use
`wk_step_retry` for errors or `wk_step_panic` before aborting.
The SDK keeps up to 1,024 bytes of exception text at a UTF-8 boundary.
An empty message becomes `handler failed`. Keep secrets out of these
messages. A raw Wasm trap can lose its text. The engine still retries.

The engine saves the attempt and a retry alarm before each call.
A crash before the answer is saved can repeat that position. It
keeps the exact input and signal. The first retry waits one second.
The delay doubles up to five minutes. Each position has a budget of
12 saved failures. Missing handlers, explicit retries and lost calls
all count. The provider may have charged the card before a reply was
lost. The run can still fail after payment. If the engine dies before
saving a failure, that attempt only increases the delay. On the twelfth
failure the engine takes the exhaustion step in that reply or fails
the run.

## The order in five languages

These functions come from the examples. Each linked file includes
the actor hooks and the payment call. The charge step checks the signal,
uses the key for payment and saves the receipt with the reply.

### Rust

[Order handler](../examples/order-steps/src/lib.rs). Use `workflow::steps`. Return `Ok(None)` for unknown work.

```rust
fn order(step: &Step) -> Result<Option<Move>, String> {
    if step.definition != "v1" {
        return Ok(None);
    }
    let answer = match step.name.as_str() {
        "reserve" => Move::sleep(b"reserved", Next::new("approval", &step.input[..]), 100),
        "approval" => Move::wait([], Next::new("charge", &step.input[..]), "approved", 60_000),
        "charge" => charge(step)?,
        "ship" => Move::Done([b"shipped ".as_slice(), &step.input].concat()),
        _ => return Ok(None),
    };
    Ok(Some(answer))
}
```

### Python

[Order handler](../examples/py-order-steps/app.py). Import `steps` from `wasmkeep`. Return `None` for unknown work.

```python
def order(step):
    if step.definition != "v1":
        return None
    if step.name == "reserve":
        return steps.sleep(b"reserved", steps.Next("approval", step.input), 100)
    if step.name == "approval":
        return steps.wait(b"", steps.Next("charge", step.input), "approved", 60000)
    if step.name == "charge":
        return charge(step)
    if step.name == "ship":
        return steps.done(b"shipped " + step.input)
    return None
```

### Go

[Order handler](../examples/go-order-steps/main.go). Both compilers use this source. Return `nil` for unknown work.

```go
func order(step workflow.Step) *workflow.Move {
	if step.Definition != "v1" {
		return nil
	}
	switch step.Name {
	case "reserve":
		return workflow.Sleep([]byte("reserved"), workflow.Target{Name: "approval", Input: step.Input}, 100)
	case "approval":
		return workflow.Wait(nil, workflow.Target{Name: "charge", Input: step.Input}, "approved", 60000)
	case "charge":
		return charge(step)
	case "ship":
		return workflow.Done(append([]byte("shipped "), step.Input...))
	}
	return nil
}
```

### C

[Order handler](../examples/c-order-steps/order_steps.c). Link `wasmkeep_steps.c` and `wasmkeep_wire.c`. Reply once.
The helper copies the bytes. Return without a reply for unknown work.

```c
static void order(const wk_step *s, wk_step_reply *out) {
  if (!is(s->definition, "v1"))
    return;
  if (is(s->name, "reserve"))
    wk_step_sleep(out, wk_str("reserved"), (wk_step_target){wk_str("approval"), s->input}, 100);
  else if (is(s->name, "approval"))
    wk_step_wait(out, wk_str(""), (wk_step_target){wk_str("charge"), s->input}, wk_str("approved"), 60000);
  else if (is(s->name, "charge"))
    charge(s, out);
  else if (is(s->name, "ship")) {
    char *output = malloc(8 + s->input.len);
    if (!output) {
      wk_step_retry(out, wk_str("out of memory"), NULL);
      return;
    }
    memcpy(output, "shipped ", 8);
    memcpy(output + 8, s->input.ptr, s->input.len);
    wk_step_done(out, (wk_bytes){output, 8 + s->input.len});
    free(output);
  }
}
```

### Zig

[Order handler](../examples/zig-order-steps/order_steps.zig). Zig wraps the same C helpers. Return without a reply for unknown work.

```zig
fn order(step: wk.workflow.Step) !void {
    if (!eql(u8, step.definition, "v1")) return;
    if (eql(u8, step.name, "reserve"))
        return step.sleep("reserved", .{ .name = "approval", .input = step.input }, 100);
    if (eql(u8, step.name, "approval"))
        return step.wait("", .{ .name = "charge", .input = step.input }, "approved", 60000);
    if (eql(u8, step.name, "charge")) return charge(step);
    if (eql(u8, step.name, "ship")) {
        const output = try std.mem.concat(allocator, u8, &.{ "shipped ", step.input });
        defer allocator.free(output);
        step.done(output);
    }
}
```

## Step protocol

Send a POST to `wasmkeep-steps/v1/run` on the handler actor. Start the
path with a slash. The [shared vectors](../crates/wasmkeep-sdk/src/workflow/steps/wire-vectors.txt)
give complete frames. Integers are unsigned and big endian. Counts,
positions, flags and milliseconds take eight bytes. Prefix each byte
string with its four-byte length. Text is a byte string in UTF-8.
Inputs, results and event payloads are opaque bytes.

Send definition, position, name, key, input and signal in that order.
The key is `RUN-POSITION`. Split at the last hyphen. `RUN` is opaque,
nonempty text. This engine uses 32 lowercase hex digits. `POSITION`
must match the unsigned 64-bit position in decimal without leading
zeros. A handler accepts the full range. This engine starts at zero
and stops after 1,024 positions.

Signal 0 means no wait. Signal 1 carries a payload, which can be empty.
Signal 2 means timeout. A handler refuses trailing fields with `400`
before doing any work. A new field could change what a payment means.
Use a new protocol version, on its own route, for new request fields.
The version 1 frame never changes.

Every handler reply includes this header once, even on errors and cleanup.

```http
x-wasmkeep-steps: 1;frame=133120;name=128;key=128;input=65536;event=4096
```

The first value is the protocol version. Each `name=value` after it
gives a request limit in bytes. `frame` covers the whole body. `name`
applies to the definition and step name separately. `key` covers the
whole key. All three text fields exclude LF and NUL. `input` and
`event` bound the input and event payload. Later handlers can add
parameters. Ignore unknown parameters. A future engine must respect
the limits the handler advertises.

A successful reply has status `200` and the version 1 header. Without
the header the engine retries. Its first field is a text tag.

| Tag | Remaining fields in order |
| --- | --- |
| `next` | Result, next name, next input |
| `sleep` | Result, next name, next input, delay |
| `wait` | Result, next name, next input, event name, timeout |
| `done` | Result, also the final output |
| `retry` | Error text, flag. For 1 append exhaustion name and input. For 0 stop here. |
| `fail` | Error text |

A malformed reply fails the run. This includes trailing bytes, short
fields and unknown tags. Status `400`, `409`, `413` or `422` fails the
run only with the version 1 header. The host can return the same
statuses. Without the marker the engine retries. Other non-200 answers
also request a retry.

Cleanup uses a POST to `wasmkeep-steps/v1/delete`. Send `RUN` alone.
Allow up to 126 bytes for `RUN` to leave room for `-0` in a key. A run
id that long has no room for position 10. The
handler deletes its database only if every saved key belongs to that
exact run. A late delete leaves another run's replies intact.

## Limits

| Limit | Answer when exceeded |
| --- | --- |
| Start input, 65,536 bytes | `413` |
| Result or next input, 65,536 bytes each | Handler returns `422`. The run fails. |
| Event payload, 4,096 bytes | `413` |
| 32 unmatched events | `429`. A matching event can still satisfy an open wait directly. |
| 1,024 positions | The last result is saved. Asking for another step fails the run. |
| Names and definition, 1 to 128 bytes, no LF or NUL | Bad event name gets `400`. Bad handler reply fails the run. |
| Error text, 1 to 1,024 bytes | Invalid reply fails the run. |
| Delay or timeout, 0 to 365 days | Invalid reply fails the run. |

Retention ranges from 60 seconds to 365 days. The default event limit
is 30 seconds. The caller stops waiting 5 seconds early. Allow 25
seconds for delivery and 30 seconds for the handler. If the engine
dies after sending a call, cancellation can reach it before that call
reaches the handler. Early deletion could let the old call charge a
card on a fresh actor. Keep retention longer than the longest call
if you raise the event limit.

Bad start settings return `500`. An event for a finished run gets
`409`. A status, event or cancellation for an unknown name gets `404`.

## Stored form 1

The [schema registry](../conformance/schema/patterns.json) separates
`workflow.steps` from `workflow.handler`. The engine keeps one
`wasmkeep_steps` row. Its body holds the run ID, class, definition,
retention, position, attempt and failure counts, alarm time, current
work or final state, and queued events. The handler uses
`wasmkeep_step_reply`. Both rows have a form number. An unknown form
stops the read with a diagnostic. The handler checks all rows before
it runs work or deletes the log.

The engine inserts the full settled reply in `wasmkeep_steps_result`
under its position. It updates the run row and sets the alarm inside
that same transaction. A single durable commit covers the result,
next name and input, deadline, event consumption and alarm. No earlier
handler runs to reconstruct the next step. The two actors commit
separately.

**Restore the engine and handler together.** Use the same recovery
point for both. Restoring just one can separate a run from its saved
replies. Check the provider's records before resuming a payment.
