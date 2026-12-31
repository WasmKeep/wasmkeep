# Workflows with named steps

Run work of several steps that can pause, wait and survive a restart, in Rust,
Python, Go, C or Zig. You write one handler. It does one step at a time, and
says what comes next. The engine, a class that you deploy beside it, saves each
answer and calls you again.

In TypeScript, use [replay workflows](workflows.md). A TypeScript client can
still start and follow these.

**A step can run twice.** Both calls have the same key. Send `step.key` to the
provider as its idempotency key. The provider must do the work once, give the
same answer again, and refuse the same key with other work. A payment can be
real even if the run later fails or is cancelled.

## Write a handler

Return one answer for each step. Return nothing for a definition or a name that
you do not know.

| Answer | What happens |
| --- | --- |
| `next` | Saves the result and goes to another step |
| `sleep` | The same, after a pause |
| `wait` | The same, when an event comes or the timeout ends |
| `done` | Ends the run with an output |
| `retry` | Tries again later. You can name the step to take when no attempts are left |
| `fail` | Ends the run with an error |

Times are in milliseconds. After a `wait`, the next step sees whether an event
came or time ran out: an empty event is not a timeout.

This order reserves stock, pauses, waits for an approval, charges and ships. The
payment call is in the linked file.

### Rust

[Whole file](../../examples/order-steps/src/lib.rs). Return `Ok(None)` for
unknown work.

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

[Whole file](../../examples/py-order-steps/app.py). Import `steps` from
`wasmkeep`.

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

[Whole file](../../examples/go-order-steps/main.go), for both compilers.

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

[Whole file](../../examples/c-order-steps/order_steps.c). Link
`wasmkeep_steps.c` and `wasmkeep_wire.c`. Reply once. The helper copies the
bytes.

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

[Whole file](../../examples/zig-order-steps/order_steps.zig). It uses the C
helpers.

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

Each file also shows how to connect the function: create the reply log when the
actor starts, then give the engine's class and your function to the helper. The
[API reference](../reference/api.md#named-steps) has the names.

**Your own SQL.** Use plain SQL in the function. The helper saves it in one
transaction with your answer, also with `fail`, and undoes it on a retry or an
error.

**Errors.** A Python exception, a Go panic, or an error in Rust or Zig asks for
a retry with its text, up to 1,024 bytes. Keep secrets out of it. In C, call
`wk_step_retry`, or `wk_step_panic` before you abort. In Zig, add
`pub const panic = wk.workflow.panic;` to the root file to get the text of a
panic.

## Deploy it

1. Take `workflow.wasm`, the engine, from `wasmkeep-components-<version>.tar.gz`
   in the [release](https://github.com/WasmKeep/wasmkeep/releases) of your
   nodes. [Check the archive](../deploy/single-node.md#1-install-the-binary).
2. Build your handler with one of these, from the root of the repository. Cargo
   writes it under `target/wasm32-wasip2/release`, the scripts beside
   themselves.

   ```sh
   (cd examples/order-steps && cargo build --release --locked --target wasm32-wasip2)
   examples/py-order-steps/build.sh
   examples/go-order-steps/build.sh
   examples/go-std-order-steps/build.sh
   examples/c-order-steps/build.sh
   examples/zig-order-steps/build.sh
   ```

3. Add both classes to the [project file](../reference/project-file.md):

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

4. Put [orders.env](../../examples/order-steps/orders.env) beside it and change
   its values:

   | Setting | Example | Meaning |
   | --- | --- | --- |
   | `CALLER` | `app` | The only class that can start and follow runs. `front` is the app's front |
   | `HANDLER` | `order-steps` | Your handler's class |
   | `DEFINITION` | `v1` | The version of the steps, which your handler checks |
   | `FIRST` | `reserve` | The first step |
   | `RETENTION_MS` | `604800000` | How long a finished run is kept. Optional: 7 days. 60 seconds to 365 days |

5. Set `PROVIDER_URL` for the handler, and allow outbound requests to it. It
   must answer `200` to a `POST`, in at most 4,096 bytes.
6. Try it with `wasmkeep dev` and the [example's
   routes](../../examples/order-steps/README.md#try-an-order). **They have no
   authentication: protect them before you deploy.**

- **Use each class for this only,** and do not set `expire-after-idle` on them.
  The engine refuses a database of a replay workflow.
- The order `one` uses the actors `orders/one` and `order-steps/one`. A handler
  cannot call the engine that waits for it.
- **To change the steps, use a new `DEFINITION`.** A run keeps the definition,
  handler and first step that it started with. Keep the old steps until those
  runs have ended, and the handler's class until their retention is over:
  without it, the engine cannot clean up, and the IDs stay taken.

## Start, follow and cancel

Use the [workflow client](workflows.md#start-and-follow-a-workflow) of your
language, with the engine's class: `start`, `send_event`, `status` and `cancel`.

- **A start with an ID that exists** returns that run's status.
- **An event can come before its wait.** Each wait takes the oldest event of its
  name. One that is sent twice counts twice: the second stays for a later wait.
  One that comes at the deadline or later is too late for that wait.
- **A cancel waits for the step that is running.** If that step ends the run,
  its answer wins. A cancel does not undo a payment.
- **Do not use an ID again too soon.** After the retention, the engine deletes
  the handler's data and its own, and the ID is free. A late event or cancel
  would then reach the new run.

## Retries and failure

- A step that fails is tried again after 1 second, then 2, 4 and so on, up to 5
  minutes.
- **After 12 failures the run fails,** or takes the step that you named in
  `retry`. A missing handler and a lost call count too. The provider may have
  done the work: check before you pay again.
- The input and the event are the same on each try.
- **Restore the engine and the handler together,** to the same moment. Otherwise
  a run can lose its saved answers. Check the provider's records before you let
  a payment go on.

## Limits

| Limit | What happens past it |
| --- | --- |
| Start input: 65,536 bytes | `413` |
| Result, or input of the next step: 65,536 bytes each | The run fails |
| Event: 4,096 bytes | `413` |
| Events that wait: 32 | `429`, unless a wait takes it at once |
| Steps in a run: 1,024 | The run fails |
| Names and definition: 1 to 128 bytes, no newline or NUL | `400` for an event, else the run fails |
| Error text: 1,024 bytes | The run fails |
| Pause or timeout: 365 days | The run fails |

A step has about 30 seconds, the limit of an event. If you raise that limit,
keep `RETENTION_MS` longer than the longest call: a call that arrives after the
cleanup could charge a card again.

An unknown run answers `404`, an event for a finished one `409`, and wrong
settings `500`.

## Protocol, for your own handler

You need this only to write a handler without an SDK. The [test
vectors](../../crates/wasmkeep-sdk/src/workflow/steps/wire-vectors.txt) have
complete messages.

**Request.** The engine sends a `POST` to `wasmkeep-steps/v1/run`, with a slash
before it. The body has the definition, position, name, key, input and signal,
in that order.

- Integers are unsigned and big endian, in eight bytes. A byte string has its
  length before it, in four bytes. Text is UTF-8.
- The key is `RUN-POSITION`. Split it at the last hyphen. The position has no
  leading zeros and must match.
- Signal 0 is no wait, 1 is an event with its payload, 2 is a timeout.
- Refuse extra bytes with `400`, before any work. Version 1 never changes.
- Refuse the same key with other work with `409`. Give the saved answer when the
  work is the same.

**Reply.** Send this header once on every reply, errors too. It gives your
limits in bytes:

```http
x-wasmkeep-steps: 1;frame=133120;name=128;key=128;input=65536;event=4096
```

A success is `200`. Its body starts with a text tag:

| Tag | Fields that follow |
| --- | --- |
| `next` | Result, next name, next input |
| `sleep` | Result, next name, next input, delay |
| `wait` | Result, next name, next input, event name, timeout |
| `done` | Result, which is the output |
| `retry` | Error text, then 1 with a step's name and input to take at the end, or 0 |
| `fail` | Error text |

- With the header, `400`, `409`, `413` and `422` fail the run. So does a
  malformed body.
- Any other status, or a reply without the header, is tried again.

**Cleanup.** A `POST` to `wasmkeep-steps/v1/delete` has `RUN` alone, 126 bytes
at most. Delete the database only if every saved key belongs to that run.

The SDKs save each answer in the actor's database, in [tables of their
own](languages.md#the-sdks-own-tables).
