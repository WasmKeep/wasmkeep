// `@wasmkeep/sdk/nats` over a stand-in host (test/nats-stub.ts).

import { test } from "node:test";
import assert from "node:assert/strict";
import * as nats from "../src/nats";
import { calls, next, reset } from "./nats-stub";

test("a publish sends text as UTF-8, headers in order, and no jetstream", () => {
  reset();
  nats.publish("events", "orders.created", "héllo", { headers: [["A", "1"], ["A", "2"]], timeoutMs: 500 });
  assert.equal(calls[0].fn, "publish");
  assert.equal(calls[0].subject, "orders.created");
  assert.deepEqual(calls[0].payload, new TextEncoder().encode("héllo"));
  assert.deepEqual(calls[0].headers, [
    { name: "A", value: "1" },
    { name: "A", value: "2" },
  ]);
  assert.deepEqual(calls[0].options, { jetstream: false, timeoutMs: 500 });
});

test("a publish to a stream returns its acknowledgement", () => {
  reset();
  next.ack = { stream: "ORDERS", sequence: 7n, duplicate: true };
  const ack = nats.publishToStream("events", "orders.created", new Uint8Array([1, 2]), {
    headers: { "Nats-Msg-Id": "k1" },
  });
  assert.deepEqual(ack, { stream: "ORDERS", sequence: 7n, duplicate: true });
  assert.deepEqual(calls[0].options, { jetstream: true });
  assert.deepEqual(calls[0].headers, [{ name: "Nats-Msg-Id", value: "k1" }]);
  // No acknowledgement where one was asked for: an unknown outcome.
  reset();
  next.ack = null;
  assert.throws(
    () => nats.publishToStream("events", "orders.created", "x"),
    (e: unknown) => e instanceof nats.NatsError && e.kind === "unknown-outcome" && e.unknownOutcome,
  );
});

test("a request returns the reply's headers and body", () => {
  reset();
  next.reply = { headers: [{ name: "Content-Type", value: "text/plain" }], payload: new TextEncoder().encode("42") };
  const reply = nats.request("events", "pricing.quote", "sku-1");
  assert.equal(nats.text(reply), "42");
  assert.equal(nats.header(reply, "content-type"), "text/plain");
  assert.equal(nats.header(reply, "missing"), undefined);
  assert.deepEqual(calls[0].options, {});
});

test("errors say whether the message may have gone", () => {
  const thrown = (payload: unknown, call: "publish" | "request" = "publish") =>
    nats.lifted(Object.assign(new Error("host"), { payload }), call) as nats.NatsError;
  assert.ok(thrown({ tag: "no-responders" }).safeToRetry);
  assert.ok(thrown({ tag: "connect", val: { tag: "unavailable", val: "pool busy" } }).safeToRetry);
  assert.ok(thrown({ tag: "connect", val: { tag: "timeout" } }).unknownOutcome);
  assert.ok(thrown({ tag: "connect", val: { tag: "unknown-outcome", val: "broke" } }).unknownOutcome);
  assert.equal(thrown({ tag: "connect", val: { tag: "too-large" } }).unknownOutcome, false);
  assert.ok(thrown({ tag: "connect", val: { tag: "too-large" } }, "request").unknownOutcome);
  const js = thrown({ tag: "jetstream", val: { code: 400, errCode: 10071, description: "wrong last sequence: 3" } });
  assert.equal(js.kind, "jetstream");
  assert.equal(js.errCode, 10071);
  assert.equal(js.message, "jetstream 400 (10071): wrong last sequence: 3");
  assert.equal(thrown({ tag: "server", val: "Permissions Violation" }).known, "server");
  assert.equal(thrown({ tag: "connect", val: { tag: "from-a-newer-host", val: "x" } }).known, undefined);
  reset();
  next.error = { tag: "connect", val: { tag: "not-allowed", val: "a subject starting with `$SYS.` is refused" } };
  assert.throws(
    () => nats.request("events", "$SYS.x", ""),
    (e: unknown) => e instanceof nats.NatsError && e.kind === "not-allowed" && !e.safeToRetry,
  );
});
