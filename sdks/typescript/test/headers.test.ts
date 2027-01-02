// Headers are ordered (name, value) pairs: names compare without case, `get`
// is the first value, `getAll` every value in order, `append` adds, `set`
// replaces all, and Set-Cookie is never joined with a comma.

import { test } from "node:test";
import assert from "node:assert/strict";
import { install } from "./host-stub";
import { actors } from "../src/actors";
import { HeaderList, fieldsToPairs, firstValues, responsePairs } from "../src/headers";
import { header as wireHeader } from "../src/wire";

const COOKIES: [string, string][] = [
  ["set-cookie", "a=1; Expires=Wed, 21 Oct 2026 07:28:00 GMT"],
  ["x-other", "o"],
  ["Set-Cookie", "b=2"],
];

test("get is the first value and getAll every value, in order, whatever the case", () => {
  const h = new HeaderList(COOKIES);
  assert.equal(h.get("SET-COOKIE"), "a=1; Expires=Wed, 21 Oct 2026 07:28:00 GMT");
  assert.deepEqual(h.getAll("set-Cookie"), ["a=1; Expires=Wed, 21 Oct 2026 07:28:00 GMT", "b=2"]);
  assert.equal(h.get("missing"), undefined);
  assert.deepEqual(h.getAll("missing"), []);
  assert.equal(h.has("X-OTHER"), true);
  assert.deepEqual(h.entries(), COOKIES);
});

test("append adds without replacing, set replaces all, delete removes all", () => {
  const h = new HeaderList([["a", "1"]]);
  h.append("A", "2").append("b", "x");
  assert.deepEqual(h.getAll("a"), ["1", "2"]);
  h.set("a", "3");
  assert.deepEqual(h.entries(), [
    ["a", "3"],
    ["b", "x"],
  ]);
  h.set("c", "y");
  assert.deepEqual(h.getAll("c"), ["y"]);
  h.delete("B");
  assert.equal(h.has("b"), false);
});

test("a record with array values is one pair per value; pairs keep their order", () => {
  assert.deepEqual(new HeaderList({ "set-cookie": ["a=1", "b=2"], x: "y" }).entries(), [
    ["set-cookie", "a=1"],
    ["set-cookie", "b=2"],
    ["x", "y"],
  ]);
  const src = new HeaderList([["z", "1"]]);
  assert.deepEqual(new HeaderList(src).entries(), [["z", "1"]]);
});

test("a response keeps repeated headers and does not add a second content-type", () => {
  assert.deepEqual(responsePairs({ "Content-Type": "application/json", "Set-Cookie": ["a=1", "b=2"] }), [
    ["content-type", "application/json"],
    ["set-cookie", "a=1"],
    ["set-cookie", "b=2"],
  ]);
  assert.deepEqual(responsePairs({ "Content-Type": "a/b" }, { "set-cookie": ["x=1"] }), [
    ["content-type", "a/b"],
    ["set-cookie", "x=1"],
  ]);
  assert.deepEqual(responsePairs(undefined), [["content-type", "text/plain; charset=utf-8"]]);
  assert.deepEqual(
    responsePairs(undefined, [
      ["Set-Cookie", "a=1"],
      ["set-cookie", "b=2"],
    ]),
    [
      ["content-type", "text/plain; charset=utf-8"],
      ["set-cookie", "a=1"],
      ["set-cookie", "b=2"],
    ],
  );
});

test("headers read from the host keep every pair; the record has the first value", () => {
  const enc = new TextEncoder();
  const raw = COOKIES.map(([k, v]) => [k, enc.encode(v)] as [string, Uint8Array]);
  raw.push(["accept", enc.encode("a")], ["Accept", enc.encode("b")]);
  const pairs = fieldsToPairs(raw);
  assert.equal(pairs.length, 5);
  const rec = firstValues([...pairs, ["accept", "c"], ["constructor", "d"]]);
  assert.equal(rec["accept"], "a");
  assert.equal(rec["constructor"], "d");
  assert.equal(rec["set-cookie"], "a=1; Expires=Wed, 21 Oct 2026 07:28:00 GMT");
});

test("a call sends every header it is given and a response keeps every header it came with", () => {
  let sent: [string, string][] = [];
  install((_a, r) => {
    sent = r.headers;
    return { status: 200, headers: COOKIES, body: new Uint8Array() };
  });
  const r = actors.call("t/x", { headers: { "Set-Cookie": ["a=1", "b=2"], "X-One": "1" } });
  assert.deepEqual(sent, [
    ["Set-Cookie", "a=1"],
    ["Set-Cookie", "b=2"],
    ["X-One", "1"],
  ]);
  assert.deepEqual(r.fields.getAll("set-cookie"), ["a=1; Expires=Wed, 21 Oct 2026 07:28:00 GMT", "b=2"]);
  assert.deepEqual(r.headerList, COOKIES);
  assert.equal(r.headers["Set-Cookie"], "b=2");
  assert.equal(firstValues([["a", "1"], ["a", "2"]]).a, "1");

  actors.call("t/x", {
    headers: [
      ["a", "1"],
      ["a", "2"],
    ],
  });
  assert.deepEqual(sent, [
    ["a", "1"],
    ["a", "2"],
  ]);
});

test("the wire helper looks a header up without case in a record too", () => {
  assert.equal(wireHeader({ "X-Wasmkeep-Caller": "c" }, "x-wasmkeep-caller"), "c");
});

test("the record of first values has every name as its own field, in the order received", () => {
  const rec = firstValues([
    ["b", "1"],
    ["__proto__", "p"],
    ["a", "2"],
    ["toString", "t"],
    ["b", "3"],
    ["__proto__", "q"],
    ["hasOwnProperty", "h"],
  ]);
  assert.equal(Object.getPrototypeOf(rec), Object.prototype);
  assert.deepEqual(Object.keys(rec), ["b", "__proto__", "a", "toString", "hasOwnProperty"]);
  assert.equal(rec["__proto__"], "p");
  assert.equal(rec.b, "1");
  assert.equal(rec.toString, "t");
  assert.equal(JSON.stringify(rec), '{"b":"1","__proto__":"p","a":"2","toString":"t","hasOwnProperty":"h"}');
  assert.deepEqual(firstValues([]), {});
});

test("a response's headers are copies, from a record, pairs or a list, and the default type comes first", () => {
  const pairs: [string, string][] = [["X-A", "1"], ["x-a", "2"]];
  const list = new HeaderList([["Set-Cookie", "c=1"]]);
  const got = responsePairs(pairs, list);
  assert.deepEqual(got, [
    ["content-type", "text/plain; charset=utf-8"],
    ["x-a", "1"],
    ["x-a", "2"],
    ["set-cookie", "c=1"],
  ]);
  // What was given is as it was: the names in lower case are the copies'.
  assert.deepEqual(pairs, [["X-A", "1"], ["x-a", "2"]]);
  assert.deepEqual(list.entries(), [["Set-Cookie", "c=1"]]);
  got[3][1] = "changed";
  assert.equal(list.get("set-cookie"), "c=1");
  assert.deepEqual(responsePairs(), [["content-type", "text/plain; charset=utf-8"]]);
  assert.deepEqual(responsePairs(undefined, [["CONTENT-TYPE", "a/b"]]), [["content-type", "a/b"]]);
  assert.deepEqual(responsePairs({ a: [] }), [["content-type", "text/plain; charset=utf-8"]]);
  const entries = list.entries();
  entries[0][1] = "changed";
  assert.equal(list.get("set-cookie"), "c=1");
  const held: [string, string][] = [["a", "1"]];
  const copy = new HeaderList(held);
  held[0][1] = "changed";
  assert.equal(copy.get("a"), "1");
});

test("headers from the host are decoded as UTF-8, a byte order mark kept, a bad byte replaced", () => {
  const pairs = fieldsToPairs([
    ["a", new Uint8Array([0xef, 0xbb, 0xbf, 0x78])],
    ["b", new Uint8Array([0x68, 0xc3, 0xa9])],
    ["c", new Uint8Array([0xff, 0x41])],
    ["d", new Uint8Array()],
  ]);
  assert.deepEqual(pairs, [
    ["a", "\ufeffx"],
    ["b", "h\u00e9"],
    ["c", "\ufffdA"],
    ["d", ""],
  ]);
});

test("a response's list of headers is what its class says it is", () => {
  const shared: [string, string][] = [["X-Kept", "1"]];
  class Filtered extends HeaderList {
    override entries(): [string, string][] {
      return shared;
    }
  }
  const list = new Filtered([["x-kept", "1"], ["x-secret", "2"]]);
  assert.deepEqual(responsePairs({ "content-type": "a/b" }, list), [["content-type", "a/b"], ["x-kept", "1"]]);
  assert.deepEqual(shared, [["X-Kept", "1"]]);
});
