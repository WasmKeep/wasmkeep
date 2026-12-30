# Use WasmKeep with your Node app

## Why would I add this?

Node keeps serving your site and rendering pages. WasmKeep runs beside it
in a separate process. Add it when you need one place to make a decision
for each name and remember it across restarts.

Say a customer has one request left under a rate limit. Two requests
reach different copies of your Node app at once. Both copies ask the
same **actor**, named for that customer. It handles one request at a
time and saves the count in its own SQLite database. Only one gets through.

Other uses include a live room, a timer that must fire even after a
restart and a [workflow with several steps](../workflows.md) per order.
A timer uses an [alarm](../concepts.md#alarms). It can fire more than once.

### When it adds nothing

Skip it for pages and ordinary reads and writes on a database you already
have. Skip it too if one Node process can hold everything in memory and
start fresh after a restart.

## What does not work

WasmKeep runs WebAssembly components. It cannot run Node, Express,
Fastify or the server that renders your Next.js or SvelteKit pages.
Even a [TypeScript actor](../../examples/ts-counter) builds to WebAssembly.

## A rate limit per customer

Use the [rate limiter](../../examples/rate-limiter) in the WasmKeep
repository. You need [WasmKeep and Rust](../../README.md#install) with
the `wasm32-wasip2` target. Start at the root of the repository.
The example uses the Rust SDK in the same checkout.

```bash
cd examples/rate-limiter
wasmkeep dev --listen 127.0.0.1:18080
```

This builds the actor. Leave it running when you see
`serving limit at http://127.0.0.1:18080/actor/limit/<name>/ (access open)`.

In another terminal, save this as `limit.mjs`. It uses Node's built-in
`fetch`. You need no npm package. The first POST for each customer opens
a ten-second window. Here we allow two requests in that window.

```js
const base = "http://127.0.0.1:18080/actor/limit/";
const validId = new RegExp("^[a-z0-9-]{1,64}$");

async function checkLimit(session) {
  const id = session?.customerId;
  if (typeof id !== "string" || !validId.test(id)) return 401;

  try {
    const reply = await fetch(base + id + "?limit=2", {
      method: "POST",
      signal: AbortSignal.timeout(1000),
      redirect: "error",
    });
    await reply.text();
    if (reply.status === 200 || reply.status === 429) return reply.status;
  } catch {
    // No answer. The actor may already have counted this request.
  }
  return 503;
}

// Two sample sessions.
const alice = { customerId: "alice" };
const bob = { customerId: "bob" };
for (const session of [alice, alice, alice, bob]) {
  console.log(session.customerId, await checkLimit(session));
}
```

```bash
node limit.mjs
```

```text
alice 200
alice 200
alice 429
bob 200
```

Alice's third request gets 429. Bob still has his own allowance.
Wait ten seconds for the alarm to reset the count before trying again.
Stop `dev` with Ctrl-C when you're done.

In your route, call `checkLimit` before doing the work. Continue only
on 200. Otherwise send the status back to the browser. A missing or
invalid customer ID gets 401. If WasmKeep is down, takes over a second
or sends an unexpected status, this app refuses the request with 503.
Retrying the POST could count it twice.

The example also has an [IP limit](../project-file.md#ingress-limits).
All customers calling through the same Node address share it. It can
return 429 before the actor runs.

## Which address should Node call?

Use the HTTP address from `--listen`, then
[`/actor/<class>/<name>`](../concepts.md#addresses). Here `limit` is the
class and `alice` is the name. The first call creates that actor.
If you use the default port, change `18080` to `8080` in `base`.

Have Node verify the session and use its stable customer ID as the actor
name. Never let the browser supply the name or the limit. Anyone who can
reach this example can spend another customer's allowance or choose the
limit when a window opens.

On one server, keep `--listen` on `127.0.0.1`. Point the public proxy at
Node only. Leave WasmKeep's [HTTPS listener](../deploy/https.md) off.
Other programs on the same machine can still call the actor.

On separate servers, use a private address. Allow only your Node servers
to reach that port through the firewall. The `--cluster-listen` port is
for traffic between WasmKeep nodes.

The example sets `access = "open"` in `wasmkeep.toml`. Keep it for direct
HTTP calls from Node. The project file defaults to `internal`, which
returns 403 even to Node on the same machine.

## Live rooms

Node decides who may join. Your [WasmKeep front](../designing-for-hot-actors.md#the-fronts-half)
must check that permission. Route the room paths to WasmKeep through
your proxy. Keep `/actor/` private. The browser talks to the room with
[`@wasmkeep/sdk/browser`](../designing-for-hot-actors.md#the-pages-half).
Node does not relay the messages.

## Deploy

See [One server](../deploy/single-node.md), [Three nodes](../deploy/three-nodes.md)
and [Deploy from GitHub Actions](../deploy/from-github.md).
