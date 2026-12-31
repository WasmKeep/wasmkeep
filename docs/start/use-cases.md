# What to build with it

WasmKeep fits when your app has many small things that each keep their own data:
a room, a user, a device, an API key. Each one becomes an actor. Pick what is
closest to your app, and start from its example. [All
examples](../../examples/README.md) are listed by app and by language.

| You build | One actor for each | It uses | Example |
| --- | --- | --- | --- |
| [Chat, presence, live documents, game lobbies](#chat-and-live-rooms) | room, document or match | WebSockets, alarms | [`chat-room`](../../examples/chat-room) |
| [Rate limits and quotas](#rate-limits-and-quotas) | API key, IP or user | alarms | [`rate-limiter`](../../examples/rate-limiter) |
| [Monitors, reminders, workflows](#reminders-monitors-and-workflows) | URL, reminder or order | alarms, outbound HTTP | [`watch`](../../examples/watch), [`workflows`](../../examples/workflows) |
| [Sessions, carts, settings](#carts-sessions-and-settings) | user or cart | durable writes, alarms | [`todo-front`](../../examples/todo-front) |
| [AI agents](#ai-agents) | conversation or task | outbound HTTP, WebSockets, alarms | [`agent`](../../examples/agent) |
| [Device state](#devices) | device or site | alarms, WebSockets | |
| [Automations for each customer](#automations-for-each-customer) | customer | a database and limits each | |
| [APIs and websites that keep nothing](#apis-and-websites-that-keep-nothing) | none needed | the front, static files | [`hello`](../../examples/hello) |

## Four apps, step by step

**A booking page.** One actor for each room and day, such as
`booking/room-4:2027-03-12`.

1. Two people ask for 14:00 at the same moment. The actor takes one request,
   then the other. The first gets the hour, the second gets "taken".
2. It saves the booking with `exec-durable`, then answers.
3. It sets an alarm for the day before, which sends the reminder.

No lock, no job table, no double booking. Start from the
[booking example](../../examples/booking). Three more apps of this size: a
[contact form](../../examples/contact-form), a [live
poll](../../examples/live-poll) and [short links](../../examples/short-links).

**An online order.** One actor for each order, such as `order/8812`.

1. The order is saved, and an alarm is set in the same transaction.
2. The alarm calls the payment provider with a key made from the order. If the
   answer is lost, it calls again with the same key, so the provider can charge
   once.
3. The provider's webhook arrives at the same actor, which checks its signature
   and marks the order paid.

[Calling outside APIs](../build/apis-outside.md) builds this app, with its
[code and tests](../../examples/shop).

**An API with plans.** One actor for each API key, such as `limit/key-31`.

1. Your API asks the actor before it does the work.
2. The actor counts, and says yes or no. The count is exact, however many
   servers your API has.

[Beside your Node app](../build/beside-node.md) adds this to an app that you
already have.

**A support assistant.** One actor for each conversation, such as
`chat/ticket-502`.

1. The question is saved, and an alarm asks the model.
2. The answer goes to the page as it arrives, over a WebSocket.
3. The customer comes back a week later. The history is still there, and it used
   no memory meanwhile.

Start from the [agent](../../examples/agent).

## Beside your database

Most apps work well with stateless servers, PostgreSQL and Valkey or Redis. Keep
them. Use actors for the parts that are awkward there:

| You need | With servers, PostgreSQL and Valkey | With actors |
| --- | --- | --- |
| A chat room over WebSockets | Sticky sessions, or pub/sub to find the server that holds each socket | The room is one actor. It has the sockets, the state and the order of messages |
| Exact counters under load | Row locks and retries, or Lua scripts | One actor for each key, one event at a time. No race to handle |
| Reminders, retries, expiries | Cron, a jobs table and a lock | An alarm on the actor. It fires at least once, also when its node dies |
| Separate data for each customer | Row-level security, or a schema for each | A database for each actor, with CPU and memory limits |
| Lots of small state | One database sized for the peak | Many small databases. An idle actor uses disk, not memory |
| Something to operate | A database, a cache and app servers | One program on each server, and one bucket |

A typical split: your API and database stay, for search, billing and reports.
Chat, presence, rate limits and device state move to actors. The actors call
your API, or [read and write your database](../connect/connections.md), when the
rest of the system needs to know.

## Chat and live rooms

One actor holds the members, the recent history and the sockets. Every message
reaches the same place, in order. Sockets stay open while the actor sleeps.
Alarms close an idle match or end a turn.

The chat room also comes in [TypeScript](../../examples/ts-chat-room),
[Python](../../examples/py-chat-room), [C](../../examples/c-chat-room),
[Zig](../../examples/zig-chat-room), [Go](../../examples/go-chat-room),
[D](../../examples/d-chat-room) and [MoonBit](../../examples/moonbit-chat-room).
For thousands of people in one room, read [Busy actors](../build/hot-actors.md).

## Rate limits and quotas

One actor for each key holds the current window and its count. The count is
exact, with no shared counter. An alarm closes the window. It can also delete
the actor of an idle key, so unused keys cost nothing.

## Reminders, monitors and workflows

The actor keeps its state and its own schedule, so there is no cron or job table
to keep in step with it. A failed alarm is retried. If the node dies, another
one fires it. Use `exec-durable` for a step that must not be lost.

- For work with several steps, use [Workflows](../build/workflows.md). There is
  a [TypeScript example](../../examples/ts-workflows) too.
- [Watch](../../examples/watch) is an uptime monitor: one actor for each URL,
  and a hub that sends alerts to a webhook.

## Carts, sessions and settings

One actor for each user keeps their data. Two tabs never mix their changes,
because one event runs at a time. A request sent twice still runs twice: give
each write an id, and [record it with the
change](../build/what-saved-means.md#make-retries-safe).

## AI agents

An agent keeps a conversation and waits a lot: for a model, a tool or a person.
One actor for each conversation does this well. Between messages, it uses disk
and not memory. Two messages to one conversation are handled in order.

- **History and memory** are in the actor's SQLite database.
- **Models and tools** are called over HTTP. Only public addresses are allowed
  by default. For a model on your own network, open its range with
  `--allow-outbound`, and trust its private CA with `--outbound-ca`.
- **Answers** go to the user over a WebSocket.
- **Reminders and retries** are alarms.
- **Agents that work together** use `actors.call`. A cycle of calls ends with an
  error, so no agent hangs forever.
- **Spending limits** are a counter actor for each user or key.

Know these limits:

- **One event runs for at most 30 seconds** with `wasmkeep serve`. A long model
  call can reach that. Do one model turn or tool call in each event, save the
  progress, and start the next one with an alarm. If you embed WasmKeep, change
  `ActorConfig::wall_per_event`.
- **No model runs inside an actor.** There is no GPU access.
- **There is no vector index.** One conversation is small enough to compare in
  code. Search a large collection in pgvector or Qdrant.
- **Python and TypeScript actors use more memory** than Rust, C or Zig. See
  [Languages](../build/languages.md).
- **Tool code you did not write** runs in the sandbox, but do not trust the
  sandbox against an attacker yet: see [Security](../reference/security.md).

## Devices

One actor for each device keeps its latest state and the commands that wait for
it. An alarm notices a missed heartbeat. A WebSocket carries live control. It
can run on one small server at each site, or on a cluster with a local MinIO,
with no internet access at run time.

## Automations for each customer

One actor for each customer gives each its own database, a CPU limit for each
event and a memory limit. By default it has no files, no raw sockets, and
outbound HTTP to public addresses only.

Run your own code this way. **Do not run code from people you do not trust yet:**
the sandbox protects the server from bugs, not from a determined attacker. See
[Security](../reference/security.md).

## APIs and websites that keep nothing

Not everything needs an actor. A plain `wasi:http` component answers requests
and keeps nothing: an API, a webhook receiver, a redirect. As the app's
[front](../build/concepts.md#the-front) it can also sign users in and call
actors when it needs state.

A node serves files too: [a static site](../build/static-site.md) or [a React
app](../build/react.md). So the page, the API and the data can be one deploy.

## Where you can run it

- **One server:** one program, with the data on its disk. [Set it
  up](../deploy/single-node.md).
- **Three servers or more:** with an S3-compatible bucket that supports
  conditional writes. Each node checks this when it starts. [Choose a
  bucket](../deploy/buckets.md), then [set it up](../deploy/three-nodes.md).
- **Your own building:** everything can stay on your hardware, the bucket too.

You run it yourself, on servers that you choose. [Where it
stands](../../README.md#where-it-stands) says what it is ready for today.
