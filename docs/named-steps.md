# Workflows with named steps

An order can reserve stock, pause, wait for approval and charge a card.
Each handler returns a result and tells the engine where to resume.
After a restart the engine reads that decision from SQLite.

**A handler may run twice.** Both calls have the same key. Pass
`Step::key` to the provider as its idempotency key. The provider must
apply the effect once and return the same answer on each retry. Keep
the key for as long as the work can come back. A lost reply can leave
a real payment behind, even if the run later fails or is cancelled.

## Set up two classes

Build [workflow.wasm](../examples/patterns/workflow) and the
[Rust handler](../examples/order-steps) from this checkout.
The [project file](../examples/order-steps/wasmkeep.toml) uses the
existing Rust order client. Both workflow classes have internal access.

| Engine setting | Example | Meaning |
| --- | --- | --- |
| `CALLER` | `app` | Only this class can use the client routes. Use `front` for the app's front. |
| `HANDLER` | `order-steps` | Class that does the work |
| `DEFINITION` | `v1` | Version the handler dispatches on |
| `FIRST` | `reserve` | Initial step |
| `RETENTION_MS` | `604800000` | Time to keep a finished run. Defaults to seven days. |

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

Use [the workflow client](workflows.md#starting-and-following-instances).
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
  Each delivery counts. Resending after a lost acknowledgement can
  queue two events.
- A cancel queues behind a running call. If the answer commits first,
  its result stays saved. A final answer wins. Otherwise cancellation
  stops the remaining steps when it reaches the mailbox. It cannot
  undo an outside effect.
- Completion, failure and cancellation start retention. The alarm first
  asks the handler to delete its dedicated database. Then the engine
  deletes itself. Each delete is durable. A failed cleanup leaves the
  name occupied and the alarm retries. Once deleted, status returns
  `404`. A new start gets a fresh random run ID and fresh keys.
  Events and cancellations address the current run by name. Avoid
  reusing a name while old client requests can still arrive.

## Write a handler

Call `workflow::steps::init_handler` in `on_init`. Pass the engine class
and a function to `workflow::steps::handle`. Match both
`step.definition` and `step.name`. Return `Ok(None)` for an unknown pair.
The handler answers `404`. Return `Ok(Some(answer))` for known work.

Use plain SQL inside the function. The helper owns the transaction.
It saves local writes with the key, request and full reply. It rolls
back on retry, missing work or an error. A duplicate of saved work
gets the saved reply. Different work under a saved key gets `409`.
These rules cover local writes. Outside effects depend on the provider.

The engine saves the attempt and a retry alarm before each call.
A crash before the answer is saved can repeat that position. It
keeps the exact input and signal. The first retry waits one second.
The delay doubles up to five minutes. Missing handlers, failed calls
and explicit retries share a limit of 12 saved failures per position.
An attempt interrupted before a failure is saved only grows the delay.
On the twelfth failure the engine takes the exhaustion step supplied
in that reply or fails the run. A missing handler alone gets all 12 tries.

## Step protocol

Send a POST to `wasmkeep-steps/v1/run` on the handler actor. Start the
path with a slash. The [shared vectors](../crates/wasmkeep-sdk/src/workflow/steps/wire-vectors.txt)
give complete frames. Integers are unsigned and big endian. Counts,
positions, flags and milliseconds take eight bytes. Prefix each byte
string with its four-byte length. Text is a byte string in UTF-8.
Inputs, results and event payloads are opaque bytes.

Send definition, position, name, key, input and signal in that order.
A key is 32 lowercase hex digits, a hyphen and the zero-based position
in decimal. Signal 0 means no wait. Signal 1 carries a payload, which
can be empty. Signal 2 means timeout. A successful reply has status
`200`. Its first field is a text tag.

| Tag | Remaining fields in order |
| --- | --- |
| `next` | Result, next name, next input |
| `sleep` | Result, next name, next input, delay |
| `wait` | Result, next name, next input, event name, timeout |
| `done` | Result, also the final output |
| `retry` | Error text, flag. For 1 append exhaustion name and input. For 0 stop here. |
| `fail` | Error text |

A malformed reply fails the run. This includes trailing bytes, short
fields and unknown tags. Handler statuses `400`, `409`, `413` and `422`
fail it too. Other non-200 answers request a retry. Cleanup uses a POST
to `wasmkeep-steps/v1/delete` with the 32 lowercase hex digits of the run ID
alone. A late delete leaves another run's saved replies intact.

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

Retention ranges from one millisecond to 365 days. Bad start settings
return `500`. An event for a finished run gets `409`. A status, event
or cancellation for an unknown name gets `404`.

## Stored form 1

The [schema registry](../conformance/schema/patterns.json) separates
`workflow.steps` from `workflow.handler`. The engine keeps one
`wasmkeep_steps` row. Its body holds the run ID, class, definition,
retention, position, attempt and failure counts, alarm time, current
work or final state, and queued events. The handler uses
`wasmkeep_step_reply`. Both rows have a form number. An unknown form
stops the read with a diagnostic.

The engine inserts the full settled reply in `wasmkeep_steps_result`
under its position. It updates the run row and sets the alarm inside
that same transaction. A single durable commit covers the result,
next name and input, deadline, event consumption and alarm. No earlier
handler runs to reconstruct the next step. The two actors commit
separately. Restore the pair together. Restoring just one can separate
a run from its replies.
