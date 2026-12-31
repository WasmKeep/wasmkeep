# Use WasmKeep with your Node app

Keep your Node app for pages and ordinary requests. Run WasmKeep beside it, and
call an actor over HTTP when you need one place that decides and remembers. This
page adds a rate limit for each customer.

**It helps when** two copies of your app must not both say yes: rate limits,
live rooms, timers that survive a restart, [workflows](workflows.md).

**It does not help** for pages, for normal reads and writes on your database, or
when one Node process can keep everything in memory.

WasmKeep cannot run Node, Express or Next.js. It runs WebAssembly components,
and a [TypeScript actor](../../examples/ts-counter) is built to one.

## A rate limit for each customer

You need [WasmKeep and Rust](../../README.md#install) with the `wasm32-wasip2`
target. From the root of the WasmKeep repository, start the [rate
limiter](../../examples/rate-limiter):

```bash
cd examples/rate-limiter
wasmkeep dev --listen 127.0.0.1:18080
```

Wait for
`serving limit at http://127.0.0.1:18080/actor/limit/<name>/ (access open)`.

In another terminal, save this as `limit.mjs`. It allows two requests in ten
seconds:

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

In your route, call `checkLimit` first and continue only on `200`. If WasmKeep
does not answer within a second, this code refuses with `503`. Do not send the
POST again: it could count twice.

The example also has an [IP limit](../reference/project-file.md#limitsname).
All your customers share it, because they all come from Node's address.

## Keep the actors private

**Anyone who can reach this port can use another customer's allowance, or choose
its limit.** The example has `access = "open"`, which Node needs. With
`internal`, Node gets a `403` too.

- Let Node check the session, and use its customer ID as the actor name. Never
  take the name or the limit from the browser.
- **On one server,** keep `--listen` on `127.0.0.1`. Point your public proxy at
  Node only, and leave WasmKeep's [HTTPS port](../deploy/https.md) off. Other
  programs on that machine can still call the actor.
- **On separate servers,** use a private address, and let only your Node servers
  through the firewall. `--cluster-listen` is for WasmKeep nodes, not for Node.

## Live rooms

Browsers can talk to a room directly, without Node in between:

1. Send the room paths to WasmKeep in your proxy. Keep `/actor/` private.
2. Let your [front](live-rooms.md#write-the-front) check who may join.
3. Use [`@wasmkeep/sdk/browser`](live-rooms.md#write-the-page) in the page.

## Deploy

[One server](../deploy/single-node.md), [three nodes](../deploy/three-nodes.md)
or [from GitHub Actions](../deploy/from-github.md).
