# Examples

Complete apps that you can run, read and copy. Each app has the commands to
start it. New here? Do [Your first actor](../docs/start/first-actor.md), then
pick what is closest to your app.

## Apps

| App | What it shows | Written in |
| --- | --- | --- |
| [Booking page](booking) | Two people want the same hour: one gets it. Reminders, and a secret link to cancel | TypeScript |
| [Contact form](contact-form) | A form for any website, with a trap for robots, a webhook and an owner's page | TypeScript |
| [Live poll](live-poll) | One vote for each visitor, results that move on every open page, closes by itself | TypeScript |
| [Short links](short-links) | Your own link shortener: clicks of each day, links that end | TypeScript |
| [Todo app with a page](react-todos) | A React page that changes while others edit the same list | TypeScript |
| [Lobby for thousands](ts-big-room) | One live room, spread over many actors, with a client that reconnects | TypeScript |
| [AI assistant](agent) | Asks a model, shows the answer as it arrives, keeps the conversation | Rust |
| [Shop](shop) | Takes an order, charges a payment provider once, checks its webhook | Rust |
| [Uptime monitor](watch) | Checks sites on a timer, alerts Slack or Discord, live status page | Rust |
| [Rate limiter](rate-limiter) | Counts requests for each customer, and refuses the rest | Rust |
| [Orders that survive a crash](orders) | How to test that nothing is lost when a server dies | Rust |
| [Hello](hello) | A function that keeps nothing: no actor, no database | Rust |

## The same app in your language

| App | What it shows | Rust | TypeScript | Python | Go | C | Zig |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **Counter** | The smallest actor: one number for each name | [Rust](counter) | [TypeScript](ts-counter) | [Python](py-counter) | [Go](go-counter) | [C](c-counter) | [Zig](zig-counter) |
| **Chat room** | WebSockets, history, rooms that sleep while people stay connected | [Rust](chat-room) | [TypeScript](ts-chat-room) | [Python](py-chat-room) | [Go](go-chat-room) | [C](c-chat-room) | [Zig](zig-chat-room) |
| **Todo app** | Sign-in, a page and an API, private data for each user | [Rust](todo-front) | [TypeScript](ts-todo-front) | [Python](py-todo-front) | [Go](go-todo-front) | [C](c-todo-front) | [Zig](zig-todo-front) |
| **Jobs** | A key-value store and a queue | [Rust](jobs) | [TypeScript](ts-jobs) | [Python](py-jobs) | [Go](go-jobs) | [C](c-jobs) | [Zig](zig-jobs) |
| **Scheduled report** | Work that runs at a set time | [Rust](scheduled-job) | [TypeScript](ts-scheduled-job) | [Python](py-scheduled-job) | [Go](go-scheduled-job) | [C](c-scheduled-job) | [Zig](zig-scheduled-job) |
| **Order in steps** | A workflow that goes on after a crash, step by step | [Rust](order-steps) |  | [Python](py-order-steps) | [Go](go-order-steps) | [C](c-order-steps) | [Zig](zig-order-steps) |
| **Order workflow** | The same idea, written as one function | [Rust](workflows) | [TypeScript](ts-workflows) |  |  |  |  |
| **Page views** | Counting many visits at once |  | [TypeScript](ts-page-views) |  | [Go](go-page-views) |  |  |
| **Sharded store** | A key-value store that splits as it grows (preview) | [Rust](sharded-kv) | [TypeScript](ts-sharded-kv) | [Python](py-sharded-kv) | [Go](go-sharded-kv) | [C](c-sharded-kv) | [Zig](zig-sharded-kv) |
| **Shared database** | One actor that keeps tables for the whole app | [Rust](db) | [TypeScript](ts-db) |  |  |  |  |

The Rust page-view counter is the [tree](patterns/tree) in `patterns`.

## Connect a service you have

| Service | What it shows | Written in |
| --- | --- | --- |
| PostgreSQL | Orders of each customer, written once | [Rust](pg), [TypeScript](ts-pg) |
| MySQL and MariaDB | The same orders | [Rust](mysql) |
| Redis and Valkey | Visits of each page | [Rust](redis), [TypeScript](ts-redis) |
| NATS | Order events, and a question to another service | [Rust](nats) |

## Experimental languages and builds

| Language | Examples |
| --- | --- |
| D | [counter](d-counter), [chat room](d-chat-room), [jobs](d-jobs) |
| MoonBit | [counter](moonbit-counter), [chat room](moonbit-chat-room), [jobs](moonbit-jobs) |
| C# | [counter](csharp-counter) |
| Blood | [counter](blood-counter) |
| Goose | [counter](goose-counter) |
| Standard Go, in place of TinyGo | [counter](go-std-counter), [chat room](go-std-chat-room), [jobs](go-std-jobs), [order in steps](go-std-order-steps) |
| Rust, for WASI 0.3 | [counter](counter-p3) |

[`patterns`](patterns) has the ready-made classes that these apps use: the big
room, the database, the counting tree and the workflow engine.

Built something that others could learn from? [Add
it](../CONTRIBUTING.md).
