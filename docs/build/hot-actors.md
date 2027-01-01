# Busy actors

One actor does one thing at a time. If too much work reaches it, requests wait,
then get `429`. More servers do not help: only more actors do. This page shows
what to change.

| The problem | Do this |
| --- | --- |
| Many writes, each one waits for the bucket | [Send several changes at once](#send-several-changes-at-once) |
| One actor for unrelated things | [Split it](#split-the-actor) |
| Many callers add to one total, such as page views | [Count across many callers](#count-across-many-callers) |
| Clients send more than you can handle | [Refuse extra work](#refuse-extra-work) |
| Thousands of people in one room | [Large rooms](live-rooms.md) |

## Find out what is slow

An actor stops at these limits. Raising them makes events longer, not faster:

| Limit | Default |
| --- | --- |
| Events that wait for one actor | 1,024, then `429` |
| CPU of one event | 50 ms for your code, 2 s for all its SQL |
| Time of one event | 30 s. A slow API call holds up everybody else |
| Open WebSockets | 1,000 for an actor, 50,000 for a node, then `503` |

Look at `wasmkeep_mailbox_wait_seconds`: it is how long events wait for their
turn. If it grows while the CPU is low, the actor probably waits for the bucket.
With WebSockets, overload shows as slow messages, not as `429`. See
[Monitoring](../operate/monitoring.md).

## Send several changes at once

In the default mode, each durable write waits for one upload to the bucket. Ten
writes in ten requests wait ten times. Ten writes in one transaction wait once.

- **You have several changes ready:** send them in one request. Use one
  transaction with a durable commit at the end, then answer
  ([example](what-saved-means.md#save-before-answering)).
- **Changes come one at a time:** let your client send the first one now, and
  collect the others while it waits. Then send those together, in order. Set a
  maximum for how many can wait. They are not saved until the answer comes.
- **Many separate callers write to one actor:** look at the [`gated` and
  `batched` modes](what-saved-means.md#choose-a-write-mode). They let the actor
  go on while an upload runs.
- **For a database actor or a queue,** use `batch` or `send_batch`
  ([names](../reference/api.md#the-clients)).

Give each change an ID, so that you can [send it again
safely](what-saved-means.md#make-retries-safe). Keep a list small enough for the
limits above.

One local test on 2026-12-28, where ten writers on 0.25.0 shared an actor, half
the work was reads, and the bucket took 200 ms longer than usual:

| The client sent | Changes saved each second |
| --- | ---: |
| One at a time | 4.8 |
| Up to ten that were waiting | 24 |
| Ready lists of ten | 48 |

These are medians of three runs ([method and all
results](../../bench/results/2026-12-28-a2bf5d02-dirty-hot-ledger/README.md)).
Measure with your own bucket.

### Collect messages in memory

An actor can keep messages in memory for a short time, save them in one durable
commit, and send them to all sockets in one frame. **Until that commit, they are
not saved.** Set an alarm when the first one arrives, limit how many you keep,
and tell clients "saved" only after the commit. Do not keep a transaction open
between events.

In [a trial on one workstation](../about/measurements.md#a-workstation-trial), a
room that did this every 50 ms sent 1,000 messages a second to 1,000 sockets,
with a p99 of 66 ms.

## Split the actor

Use one actor for the smallest thing that needs its own order:

| Too much in one place | Split into |
| --- | --- |
| All sessions | One actor for each user |
| One database for all customers | One actor for each customer |
| One queue for all jobs | One queue for each kind of job |
| One big key-value store | [Several shards](kv-and-queues.md#key-value), or a [sharded map](sharded-maps.md) (preview) that you can split while it runs |

**Keep together what must change together.** There is no transaction across two
actors. And do not send every request through one "manager" actor: it becomes
the next busy one.

New actors spread over your nodes. [How it
scales](../operate/failover-and-scaling.md#how-it-scales) says how, and when
running actors move.

## Count across many callers

**This is a preview.** For page views, likes or a quota, use an **aggregation
tree**. Each add goes to one of a few *leaf* actors. Every two seconds each leaf
sends its sum to one *sum* actor. The total is a few seconds late.

Take `tree.wasm` and `directory.wasm` from the release's
[components](sharded-maps.md#deploy-a-sharded-map), and add them to
`wasmkeep.toml`:

```toml
[classes.leaf]
component = "tree.wasm"
access = "internal"
writes = "batched"

[classes.sum]
component = "tree.wasm"
access = "internal"
writes = "batched"

[classes.directory]
component = "directory.wasm"
access = "internal"
```

Then use your SDK's client, `aggregate` (`wk_aggregate` in C):

```ts
const views = new aggregate.Client("views", { route: { leaves: 8 } });
views.setup(8);                                       // once, or to grow
views.add(visitor, [["total", 1n], ["page:42", 1n]]); // any key that spreads the callers
const [total] = views.read(["total"]);                // { count, sum }, or undefined
```

- **A plain `add` can be lost** if its node dies: about the last second.
  `addDurable` (`add_durable` in Rust and Python) waits until it is in the bucket.
- **An add that is sent twice counts twice.** The client never repeats one that
  may have run.

Settings, in the `config` file of both classes, with the same values:

| Name | Meaning |
| --- | --- |
| `FLUSH_EVERY_MS` | How often a leaf sends its sum: 200 to 60000, default 2000 |
| `LEAF_CLASS`, `SUM_CLASS`, `DIRECTORY_CLASS` | Your class names, if they differ. Tell the client too |

A wrong value gives a `500` that names it. Examples:
[TypeScript](../../examples/ts-page-views), [Go](../../examples/go-page-views).
[How it works](../adr/0047-aggregation-trees-on-the-directory.md).

## Refuse extra work

Say no before the queue is full:

- **For each address or header value,** set [ingress
  limits](../reference/project-file.md#limitsname) in `wasmkeep.toml`. They
  count on each node.
- **For each user or key,** call a [limiter actor](../../examples/rate-limiter)
  from your [front](concepts.md#the-front), then the working actor. A front
  keeps nothing between requests, so it cannot count alone. Do not use one
  limiter for all traffic.
- **For WebSockets,** the front only sees the connection. Limit messages in the
  actor.

Make the classes `internal`, so that nobody goes around the front. Answer with
`Retry-After`, and let clients wait longer after each try. Stop floods in your
proxy or CDN.

## Many people in one room

One actor holds up to 1,000 sockets by default. For more, use the SDK's
[live room](live-rooms.md): it spreads the sockets over several actors.
