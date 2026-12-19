// `@wasmkeep/sdk/redis` over a stand-in host (test/redis-stub.ts): the
// arguments sent, the reply tree rebuilt from the host's flat nodes (the
// cases of the Rust SDK's `wasmkeep_sdk::redis` tests), and the errors.

import { test } from "node:test";
import assert from "node:assert/strict";
import * as redis from "../src/redis";
import { calls, next, reset } from "./redis-stub";

const enc = (s: string) => new TextEncoder().encode(s);
const text = (b: Uint8Array) => new TextDecoder().decode(b);
const bulk = (s: string): redis.Node => ({ tag: "bulk", val: enc(s) });
const vbulk = (s: string): redis.Value => ({ tag: "bulk", val: enc(s) });
const NIL: redis.Value = { tag: "nil" };

test("a flat reply is rebuilt into its tree", () => {
  // `XRANGE`'s shape: entries of [id, [field, value, ...]].
  const tree = redis.fromNodes([
    { tag: "array", val: 2 },
    { tag: "array", val: 2 },
    bulk("1-0"),
    { tag: "array", val: 2 },
    bulk("f"),
    bulk("v"),
    { tag: "array", val: 2 },
    bulk("2-0"),
    { tag: "array", val: 0 },
  ]);
  const entries = redis.asArray(tree)!;
  assert.equal(entries.length, 2);
  assert.equal(redis.asString(redis.asArray(entries[0]!)![0]!), "1-0");
  assert.deepEqual(redis.asArray(entries[0]!)![1], { tag: "array", val: [vbulk("f"), vbulk("v")] });
  assert.deepEqual(redis.asArray(entries[1]!)![1], { tag: "array", val: [] });
  assert.deepEqual(redis.fromNodes([{ tag: "map", val: 1 }, { tag: "status", val: "k" }, { tag: "integer", val: 3n }]), {
    tag: "map",
    val: [[{ tag: "status", val: "k" }, { tag: "integer", val: 3n }]],
  });
  assert.deepEqual(redis.fromNodes([{ tag: "map", val: 0 }]), { tag: "map", val: [] });
  // Cut short: as far as it goes, no throw.
  assert.deepEqual(redis.fromNodes([{ tag: "array", val: 3 }, { tag: "nil" }]), { tag: "array", val: [NIL] });
  assert.deepEqual(redis.fromNodes([{ tag: "array", val: 2 }, { tag: "array", val: 2 }, bulk("x")]), {
    tag: "array",
    val: [{ tag: "array", val: [vbulk("x")] }],
  });
  assert.deepEqual(redis.fromNodes([{ tag: "map", val: 2 }, bulk("a"), bulk("1"), bulk("b")]), {
    tag: "map",
    val: [
      [vbulk("a"), vbulk("1")],
      [vbulk("b"), NIL],
    ],
  });
  assert.deepEqual(redis.fromNodes([]), NIL);
  // Nodes past the reply's end are not part of it.
  assert.deepEqual(redis.fromNodes([{ tag: "integer", val: 1n }, { tag: "integer", val: 2n }]), { tag: "integer", val: 1n });
  // Every leaf as it came, an error inside an array included.
  assert.deepEqual(
    redis.fromNodes([
      { tag: "array", val: 4 },
      { tag: "double", val: 1.5 },
      { tag: "boolean", val: true },
      { tag: "error", val: "ERR inside" },
      { tag: "nil" },
    ]),
    { tag: "array", val: [{ tag: "double", val: 1.5 }, { tag: "boolean", val: true }, { tag: "error", val: "ERR inside" }, NIL] },
  );
});

test("a deeply nested reply does not exhaust the stack", () => {
  const depth = 100_000;
  const nodes: redis.Node[] = [];
  for (let i = 0; i < depth; i++) nodes.push({ tag: "array", val: 1 });
  nodes.push({ tag: "integer", val: 7n });
  let v = redis.fromNodes(nodes);
  for (let i = 0; i < depth; i++) v = redis.asArray(v)![0]!;
  assert.equal(redis.asInteger(v), 7n);
});

test("arguments take strings, bytes and numbers", () => {
  reset();
  redis.command("cache", ["SET", "k", new Uint8Array([0, 255]), 60, 12345678901234567890n, 1.5, "é"]);
  assert.equal(calls.length, 1);
  const [args] = calls[0]!.commands;
  assert.deepEqual(
    args!.map((a) => Array.from(a)),
    [
      Array.from(enc("SET")),
      Array.from(enc("k")),
      [0, 255],
      Array.from(enc("60")),
      Array.from(enc("12345678901234567890")),
      Array.from(enc("1.5")),
      [0xc3, 0xa9],
    ],
  );
  // A view into a larger buffer sends its own bytes only.
  const big = new Uint8Array([1, 2, 3, 4]);
  assert.deepEqual(Array.from(redis.toBytes(big.subarray(1, 3))), [2, 3]);
  assert.throws(() => redis.toBytes(Number.NaN), RangeError);
  assert.throws(() => redis.toBytes(Infinity), RangeError);
  assert.throws(() => redis.toBytes({} as unknown as redis.Arg), TypeError);
});

test("command sends the binding, the options, and answers the reply", () => {
  reset();
  next.reply = { nodes: [bulk("Ada")] };
  const v = redis.command("cache", ["HGET", "user:1", "name"], { timeoutMs: 250 });
  assert.equal(redis.asString(v), "Ada");
  assert.deepEqual(redis.asBytes(v), enc("Ada"));
  assert.equal(calls[0]!.fn, "command");
  assert.equal(calls[0]!.binding, "cache");
  assert.deepEqual(calls[0]!.options, { timeoutMs: 250 });
  redis.command("cache", ["PING"]);
  assert.deepEqual(calls[1]!.options, {});
});

test("pipeline and atomic answer one result per command", () => {
  for (const fn of ["pipeline", "atomic"] as const) {
    reset();
    next.results = [
      { tag: "ok", val: { nodes: [{ tag: "integer", val: 2n }] } },
      { tag: "err", val: "WRONGTYPE Operation against a key holding the wrong kind of value" },
      { tag: "ok", val: { nodes: [{ tag: "array", val: 2 }, bulk("a"), bulk("b")] } },
    ];
    const got = redis[fn]("cache", [["INCR", "n"], ["GET", "list"], ["LRANGE", "list", 0, -1]], { timeoutMs: 100 });
    assert.deepEqual(got, [
      { ok: true, value: { tag: "integer", val: 2n } },
      { ok: false, error: "WRONGTYPE Operation against a key holding the wrong kind of value" },
      { ok: true, value: { tag: "array", val: [vbulk("a"), vbulk("b")] } },
    ]);
    assert.equal(calls[0]!.fn, fn);
    assert.deepEqual(
      calls[0]!.commands.map((c) => c.map(text)),
      [["INCR", "n"], ["GET", "list"], ["LRANGE", "list", "0", "-1"]],
    );
    assert.deepEqual(calls[0]!.options, { timeoutMs: 100 });
  }
});

test("helpers read one kind of reply each", () => {
  const status: redis.Value = { tag: "status", val: "OK" };
  assert.equal(redis.asString(status), "OK");
  assert.equal(redis.asBytes(status), undefined);
  assert.equal(redis.asString({ tag: "bulk", val: new Uint8Array([0xff]) }), undefined);
  assert.equal(redis.asString({ tag: "integer", val: 1n }), undefined);
  assert.equal(redis.asInteger({ tag: "bulk", val: enc("1") }), undefined);
  assert.equal(redis.asArray(status), undefined);
  assert.equal(redis.isNil(NIL), true);
  assert.equal(redis.isNil(status), false);
});

test("a script can write then answer an error", () => {
  reset();
  next.error = { tag: "server", val: "ERR script failed" };
  const script = "redis.call('INCR', KEYS[1]); return redis.error_reply('ERR script failed')";
  assert.throws(
    () => redis.command("cache", ["EVAL", script, "1", "counter"]),
    (e: unknown) => e instanceof redis.RedisError && e.unknownOutcome && !e.safeToRetry,
  );
});

test("only script and function commands make a server error uncertain", () => {
  reset();
  for (const name of ["eval", "EvalSha", "EVAL_RO", "EVALSHA_RO", "FCALL", "fcall_ro", "EVALX"]) {
    next.error = { tag: "server", val: "ERR failed" };
    assert.throws(
      () => redis.command("cache", [enc(name), "body", "0"]),
      (e: unknown) => e instanceof redis.RedisError && e.kind === "server" && e.unknownOutcome === (name !== "EVALX"),
    );
  }
});

test("command's errors: the server's, or the connection's", () => {
  reset();
  next.error = { tag: "server", val: "WRONGTYPE Operation against a key holding the wrong kind of value" };
  assert.throws(
    () => redis.command("cache", ["GET", "list"]),
    (e: unknown) =>
      e instanceof redis.RedisError &&
      e.kind === "server" &&
      e.known === "server" &&
      e.detail.startsWith("WRONGTYPE") &&
      e.message === "server: WRONGTYPE Operation against a key holding the wrong kind of value" &&
      !e.safeToRetry &&
      !e.unknownOutcome,
  );
  next.error = { tag: "connect", val: { tag: "unavailable", val: "pool busy" } };
  assert.throws(
    () => redis.command("cache", ["PING"]),
    (e: unknown) =>
      e instanceof redis.RedisError && e.kind === "unavailable" && e.safeToRetry && !e.unknownOutcome && e.message === "unavailable: pool busy",
  );
});

test("pipeline and atomic throw the connection's error as it is", () => {
  const cases: [unknown, string, string, boolean, boolean][] = [
    [{ tag: "not-allowed", val: "BLPOP blocks a pooled connection" }, "not-allowed", "not allowed: BLPOP blocks a pooled connection", false, false],
    [{ tag: "unavailable", val: "not held" }, "unavailable", "unavailable: not held", true, false],
    [{ tag: "timeout" }, "timeout", "timeout: the call may have run", false, true],
    [{ tag: "unknown-outcome", val: "connection closed" }, "unknown-outcome", "unknown outcome: connection closed", false, true],
    // A Redis answer is read after its commands ran: too large is an
    // unknown outcome for every call, `atomic` included.
    [{ tag: "too-large" }, "too-large", "too large: the commands may have run", false, true],
  ];
  for (const fn of ["pipeline", "atomic"] as const) {
    for (const [payload, kind, message, safe, unknown] of cases) {
      reset();
      next.error = payload;
      assert.throws(
        () => redis[fn]("cache", [["INCR", "n"]]),
        (e: unknown) => {
          assert(e instanceof redis.RedisError);
          assert.equal(e.kind, kind);
          assert.equal(e.message, message);
          assert.equal(e.safeToRetry, safe);
          assert.equal(e.unknownOutcome, unknown);
          assert.equal(e.name, "RedisError");
          return true;
        },
      );
    }
  }
  // The same through `command`'s `connect` case.
  reset();
  next.error = { tag: "connect", val: { tag: "too-large" } };
  assert.throws(
    () => redis.command("cache", ["GET", "k"]),
    (e: unknown) => e instanceof redis.RedisError && e.unknownOutcome,
  );
});

test("a kind from a newer host passes through; anything else is rethrown as it is", () => {
  const e = redis.lifted({ payload: { tag: "connect", val: { tag: "throttled", val: "later" } } });
  assert(e instanceof redis.RedisError);
  assert.equal(e.kind, "throttled");
  assert.equal(e.known, undefined);
  assert.equal(e.message, "throttled: later");
  assert.equal(e.safeToRetry, false);
  assert.equal(e.unknownOutcome, false);
  const plain = new TypeError("boom");
  assert.equal(redis.lifted(plain), plain);
  const odd = { payload: { tag: "connect", val: 3 } };
  assert.equal(redis.lifted(odd), odd);
});
