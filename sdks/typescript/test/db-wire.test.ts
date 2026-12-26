// The database client's side of the wire, against the vectors that every SDK
// reads (crates/wasmkeep-sdk/src/db/wire-vectors.txt).

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import {
  DEFAULT_LIMITS,
  DbError,
  type Outcome,
  type Param,
  type SqlValue,
  type Statement,
  decodeReply,
  decodeRequest,
  encodeRequest,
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
        if (statements.length > 0) {
          const read = decodeRequest(enc.encode(f[2]), DEFAULT_LIMITS);
          assert.deepEqual(read, statements, "and the class reads it");
        }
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
