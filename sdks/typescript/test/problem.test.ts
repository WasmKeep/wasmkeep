// The structured error envelope: producing, classifying, the shared vectors
// the Rust SDK also checks, and the limits.

import { test } from "node:test";
import assert from "node:assert/strict";
import vectors from "./fixtures/problem-vectors.json";
import { CallError, CALL_ERROR_KINDS, isCallErrorKind } from "../src/errors";
import { MAX_JSON_DEPTH, MAX_DETAILS_MEMBERS, MAX_PROBLEM_BYTES, classifyFailure, problem, problemResponse, textFault, type JsonValue } from "../src/problem";

const enc = new TextEncoder();

test("shared vectors: classification", () => {
  for (const v of vectors.decode) {
    const got = classifyFailure({ status: v.status, headers: { "content-type": v.content_type }, body: enc.encode(v.body) });
    const want = v.expect as { kind: string; code?: string; message?: string; details?: JsonValue; version?: number };
    assert.equal(got.kind, want.kind, v.name);
    if (got.kind === "problem") {
      assert.equal(got.problem.code, want.code, v.name);
      assert.equal(got.problem.message, want.message, v.name);
      assert.deepEqual(got.problem.details, want.details, v.name);
      assert.equal("details" in got.problem, "details" in want, v.name);
    }
    if (got.kind === "unsupported-version") assert.equal(got.version, want.version, v.name);
  }
});

test("shared vectors: production writes the same bytes", () => {
  for (const v of vectors.produce) {
    const r = problemResponse(v.status, { code: v.code, message: v.message, ...("details" in v ? { details: v.details as JsonValue } : {}) });
    assert.equal(r.status, v.status);
    assert.equal(r.body, v.body, v.name);
    assert.deepEqual(r.headers, { "content-type": vectors.content_type });
    // And what either SDK wrote reads back.
    const back = classifyFailure({ status: v.status, headers: r.headers as Record<string, string>, body: enc.encode(String(r.body)) });
    assert(back.kind === "problem" && back.problem.code === v.code && back.problem.message === v.message, v.name);
  }
});

test("producing refuses what a reader would refuse", () => {
  assert.throws(() => problem(200, "x", "m"), RangeError as never);
  assert.throws(() => problem(400, "bad code", "m"), RangeError as never);
  assert.throws(() => problem(400, "x", "m".repeat(513)), RangeError as never);
  assert.throws(() => problem(400, "x", "m", [[[[[[[[[1]]]]]]]]] as JsonValue), RangeError as never);
  assert.throws(() => problem(400, "x", "m", Number.NaN as JsonValue), RangeError as never);
  const wide: Record<string, JsonValue> = {};
  for (let i = 0; i < 65; i++) wide["k" + i] = 1;
  assert.throws(() => problem(400, "x", "m", wide), RangeError as never);
  assert.throws(() => problem(400, "x", "m", "d".repeat(MAX_PROBLEM_BYTES)), RangeError as never);
  assert.equal(problem(400, "x", "m").status, 400);
});

test("an oversized, non-UTF-8 or truncated envelope is malformed, not trusted", () => {
  const h = { "content-type": vectors.content_type };
  const big = enc.encode(`{"v":1,"code":"x","message":"${"m".repeat(MAX_PROBLEM_BYTES)}"}`);
  assert.equal(classifyFailure({ status: 400, headers: h, body: big }).kind, "malformed");
  assert.equal(classifyFailure({ status: 400, headers: h, body: new Uint8Array([0x7b, 0xff, 0xfe]) }).kind, "malformed");
  assert.equal(classifyFailure({ status: 400, headers: h, body: enc.encode('{"v":1,"code":"x","mess') }).kind, "malformed");
  assert.equal(classifyFailure({ status: 400, headers: h, body: new Uint8Array() }).kind, "malformed");
});

test("a plain failure keeps its status and a bounded text, or none when not text", () => {
  const long = classifyFailure({ status: 502, headers: {}, body: enc.encode("x".repeat(2000)) });
  assert(long.kind === "plain" && long.text?.length === 512);
  const bin = classifyFailure({ status: 500, headers: {}, body: new Uint8Array([0xff]) });
  assert(bin.kind === "plain" && bin.text === undefined);
});

test("call error kinds: known ones narrow, unknown ones pass through", () => {
  for (const k of CALL_ERROR_KINDS) assert.equal(new CallError(k, "m").known, k);
  const odd = new CallError("brand-new", "m");
  assert.equal(odd.known, undefined);
  assert.equal(odd.kind, "brand-new");
  assert.equal(isCallErrorKind("failed"), true);
  assert.equal(isCallErrorKind("nope"), false);
  assert(odd instanceof Error && odd.name === "CallError");
});

test("shared vectors: what the writer refuses", () => {
  for (const v of vectors.refuse) {
    const details = JSON.parse(v.details_json) as JsonValue;
    assert.throws(() => problem(400, v.code, v.message, details), RangeError as never, v.name);
  }
  assert.throws(() => problem(400, "x", "a\ud800b"), RangeError as never);
  assert.throws(() => problem(400, "x", "m", { ["a\udc00"]: 1 }), RangeError as never);
  assert.equal(problem(400, "x", "\ud83d\ude00").status, 400); // a pair is fine
});

test("hostile nesting is classified, never thrown", () => {
  const h = { "content-type": vectors.content_type };
  for (const n of [17, 100, 8000, 50000]) {
    const body = enc.encode(`{"v":1,"code":"x","message":"m","extra":${"[".repeat(n)}0${"]".repeat(n)}}`);
    assert.doesNotThrow(() => classifyFailure({ status: 400, headers: h, body }));
  }
  const body = enc.encode(`{"v":1,"code":"x","message":"m","extra":${"[".repeat(8000)}0${"]".repeat(8000)}}`);
  assert.equal(classifyFailure({ status: 400, headers: h, body }).kind, "malformed");
});

/** `textFault`, a character at a time: what the engine's own searches must agree with. */
function slowly(text: string): string | undefined {
  const stack: { object: boolean; keys: Set<string>; expectKey: boolean }[] = [];
  for (let i = 0; i < text.length; i++) {
    const top = stack[stack.length - 1], c = text[i];
    if (c === "{" || c === "[") {
      if (stack.length >= MAX_JSON_DEPTH) return "nested too deeply";
      stack.push({ object: c === "{", keys: new Set(), expectKey: c === "{" });
    } else if (c === "}" || c === "]") stack.pop();
    else if (c === "," && top?.object) top.expectKey = true;
    else if (c === ":" && top) top.expectKey = false;
    else if (c === '"') {
      let end = i + 1;
      while (end < text.length && text[end] !== '"') end += text[end] === "\\" ? 2 : 1;
      if (end >= text.length) return undefined;
      let value: string;
      try {
        value = JSON.parse(text.slice(i, end + 1)) as string;
      } catch {
        return undefined;
      }
      if (/[\ud800-\udfff]/.test(value.replace(/[\ud800-\udbff][\udc00-\udfff]/g, ""))) return "a string is not valid Unicode";
      if (top?.object && top.expectKey) {
        if (top.keys.has(value)) return "a key is repeated";
        if (top.keys.add(value).size > MAX_DETAILS_MEMBERS) return "too many members";
        top.expectKey = false;
      }
      i = end;
    }
  }
  return undefined;
}

test("the scan of a body agrees with one that goes a character at a time", () => {
  // Mostly what the scan turns on: quotes, backslashes and braces.
  const parts = ['"', '"', '"', "\\", "\\", "\\\\", '\\"', "{", "{", "}", "[", "]", ",", ":", "a", '"a":1', '"a":"b"', '{"a":', '{"a":{"a":', "\\u0061", "\\ud800", "\\udc00", "\\u00", "\\x", "é", "\ud800", " "];
  let seed = 20261226;
  const random = (below: number) => {
    // mulberry32: the same texts in each run.
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) % below;
  };
  const seen = new Map<string | undefined, number>();
  for (let i = 0; i < 8000; i++) {
    let text = i % 8 ? "" : "[".repeat(random(20));
    for (let n = 1 + random(24); n; n--) text += parts[random(parts.length)];
    const want = slowly(text);
    assert.equal(textFault(text), want, JSON.stringify(text));
    seen.set(want, (seen.get(want) ?? 0) + 1);
  }
  // Each of the faults was among them, but the many members.
  assert.deepEqual([...seen.keys()].map(String).sort(), ["a key is repeated", "a string is not valid Unicode", "nested too deeply", "undefined"]);
});
