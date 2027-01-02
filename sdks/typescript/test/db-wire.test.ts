// The database client's side of the wire, against the vectors that every SDK
// reads (crates/wasmkeep-sdk/src/db/wire-vectors.txt).

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import {
  DbError,
  type Outcome,
  type Param,
  type SqlValue,
  type Statement,
  decodeReply,
  encodeRequest,
  fromValue,
  valueFrom,
  wellFormed,
  wellFormedLoop,
  wireValue,
} from "../src/db-wire";

const enc = new TextEncoder();
const dec = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
const bytes = (hex: string) => Uint8Array.from(hex.match(/../g) ?? [], (h) => parseInt(h, 16));
const text = (hex: string) => dec.decode(bytes(hex));

/** A value of the vectors, with its SQL type. */
function param(s: string): Param & { tag: string } {
  const [tag, v] = s.split(":");
  switch (tag) {
    case "null":
      return { tag: "null" };
    case "int":
      return { tag: "integer", val: BigInt(v) };
    case "real":
      return { tag: "real", val: new DataView(bytes(v).buffer).getFloat64(0) };
    case "text":
      return { tag: "text", val: text(v) };
    case "blob":
      return { tag: "blob", val: bytes(v) };
  }
  throw new Error(s);
}

/** The same as an answer gives it: no type beside it, and an integer past
 * 2^53 as a bigint. */
function answered(s: string): SqlValue {
  const v = param(s) as { tag: string; val?: SqlValue };
  if (v.tag === "null") return null;
  return typeof v.val === "bigint" && Number.isSafeInteger(Number(v.val)) ? Number(v.val) : (v.val as SqlValue);
}

const list = (s: string) => (s === "-" ? [] : s.split(","));
const parts = (s: string) => (s === "" ? [] : s.split(" ;; "));

function outcome(s: string): Outcome {
  const [what, first, ...rows] = s.split(" ");
  if (what === "changes") return { changes: Number(first) };
  return { columns: list(first).map(text), rows: rows.map((r) => r.split(",").map(answered)) };
}

test("the wire is the one of every SDK", () => {
  const file = readFileSync("../../crates/wasmkeep-sdk/src/db/wire-vectors.txt", "utf8");
  const lines = file.split("\n").filter((l) => l !== "" && !l.startsWith("#"));
  assert(lines.length > 170);
  const wrong: string[] = [];
  for (const line of lines) {
    const f = line.split("|");
    try {
      if (f[0] === "request") {
        const statements = parts(f[1]).map((s): Statement => {
          const [kind, values, ...sql] = s.split(" ");
          return { sql: sql.join(" "), params: list(values).map(param), rows: kind === "query" };
        });
        assert.equal(encodeRequest(statements), f[2]);
        continue;
      }
      const [, status, asked, body, want] = f;
      const statements = list(asked).map((a): Statement => ({ sql: "x", rows: a === "query" }));
      const raw = body.startsWith("hex:") ? bytes(body.slice(4)) : enc.encode(body);
      const e = want.match(/^error (\S+) (\S+) (\S+) (.*)$/s);
      if (!e) {
        assert.deepEqual(decodeReply(Number(status), raw, statements), parts(want).map(outcome));
        continue;
      }
      let error: unknown = "it is read as an answer";
      try {
        decodeReply(Number(status), raw, statements);
      } catch (x) {
        error = x;
      }
      if (!(error instanceof DbError)) throw new Error(String(error));
      const got = [error.kind, error.sqlKind ?? "-", String(error.statement ?? "-"), error.message];
      assert.deepEqual(got, e.slice(1));
    } catch (x) {
      wrong.push(`${line}\n  ${(x as Error).message.split("\n").slice(0, 12).join("\n  ")}`);
    }
  }
  assert.equal(wrong.length, 0, wrong.join("\n"));
});

test("an integer of an answer is read the same whether a number holds it or not", () => {
  const spellings = [
    "0", "-0", "1", "-1", "7", "007", "+7", " 7", "7 ", "7.0", "7e0", "1e3", "0x10", "", "-", "NaN", "Infinity", "1_000",
    "9007199254740991", "-9007199254740991", "9007199254740992", "-9007199254740992", "9007199254740993",
    "9223372036854775807", "-9223372036854775808", "9223372036854775808", "-9223372036854775809",
    "123456789012345", "1234567890123456", "12345678901234567", "99999999999999999999", "1e21", "٣",
  ];
  const statements: Statement[] = [{ sql: "x", rows: true }];
  for (const s of spellings) {
    for (const cell of [{ integer: s }, { integer: s, real: "1" }, { integer: 7 }, { real: s }]) {
      const raw = enc.encode(JSON.stringify({ results: [{ columns: ["n"], rows: [[cell]] }] }));
      const v = valueFrom(JSON.parse(JSON.stringify(cell)));
      let got: unknown;
      try {
        got = (decodeReply(200, raw, statements)[0] as { rows: SqlValue[][] }).rows[0][0];
      } catch (e) {
        got = e;
      }
      if (v === undefined) assert(got instanceof DbError, `${JSON.stringify(cell)} is refused`);
      else assert.equal(got, fromValue(v), JSON.stringify(cell));
    }
  }
});

test("well-formed text is told by the engine as by the loop; a blob's hex is read in either case", () => {
  for (const s of ["", "a", "\ud83d\ude00", "\ud83d", "\ude00", "a\ud800", "\udc00a", "\ud800\ud800\udc00", "\ud800\udc00\udc00", "x".repeat(70) + "\udfff"]) {
    assert.equal(wellFormed(s), wellFormedLoop(s), JSON.stringify(s));
    assert.equal(wellFormed(s), (s as unknown as { isWellFormed(): boolean }).isWellFormed(), JSON.stringify(s));
  }
  assert.deepEqual(valueFrom({ blob: "00fFAb10" }), { tag: "blob", val: new Uint8Array([0, 255, 171, 16]) });
  assert.deepEqual(valueFrom({ blob: "" }), { tag: "blob", val: new Uint8Array() });
  for (const bad of ["0", "0g", "00 ", " 00", "0x00", "00\n"]) assert.equal(valueFrom({ blob: bad }), undefined, bad);
  assert.deepEqual(wireValue({ tag: "blob", val: new Uint8Array([0, 255, 171, 16]) }), { blob: "00ffab10" });
  // A view of another kind over the same bytes: two digits a byte all the same.
  assert.deepEqual(wireValue({ tag: "blob", val: new Uint8Array(new Uint8Array([1, 2, 3, 4]).buffer, 1, 2) }), { blob: "0203" });
});

test("a field that every object inherits is no value of a cell", () => {
  Object.defineProperty(Object.prototype, "integer", { value: "42", configurable: true });
  try {
    const raw = new TextEncoder().encode(JSON.stringify({ results: [{ columns: ["a", "b"], rows: [[{ real: "1.5" }, { blob: "00ff" }]] }] }));
    const [got] = decodeReply(200, raw, [{ sql: "x", rows: true }]) as { rows: SqlValue[][] }[];
    assert.deepEqual(got.rows, [[1.5, new Uint8Array([0, 255])]]);
  } finally {
    delete (Object.prototype as { integer?: string }).integer;
  }
});
