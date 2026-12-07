// `@wasmkeep/sdk/pg` over a stand-in host (test/pg-stub.ts), against the
// vectors the Rust SDK reads too (crates/wasmkeep-sdk/src/pg/*-vectors.txt).

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import * as pg from "../src/pg";
import { calls, next, reset } from "./pg-stub";

const vectors = (name: string) =>
  readFileSync(`../../crates/wasmkeep-sdk/src/pg/${name}-vectors.txt`, "utf8")
    .split("\n")
    .filter((l) => l !== "" && !l.startsWith("#"));

const unhex = (s: string) => Uint8Array.from(s.match(/../g) ?? [], (h) => parseInt(h, 16));
const hex = (b: Uint8Array) => Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");

/** A wire value as the vectors write it, in the host's shapes. */
function wire(s: string): pg.Value {
  const sp = s.indexOf(" ");
  const tag = sp < 0 ? s : s.slice(0, sp);
  const rest = sp < 0 ? "" : s.slice(sp + 1);
  switch (tag) {
    case "null":
      return { tag: "null" };
    case "boolean":
      return { tag, val: rest === "true" };
    case "int16":
    case "int32":
    case "float32":
    case "float64":
      return { tag, val: Number(rest) };
    case "int64":
    case "timestamptz":
      return { tag, val: BigInt(rest) };
    case "bytea":
      return { tag, val: unhex(rest) };
    case "other": {
      const [oid, ...text] = rest.split(" ");
      return { tag, val: [Number(oid), text.join(" ")] };
    }
    default:
      return { tag, val: rest } as pg.Value;
  }
}

/** A parameter as TypeScript code writes it. */
function native(s: string): pg.Param {
  const sp = s.indexOf(" ");
  const tag = sp < 0 ? s : s.slice(0, sp);
  const rest = sp < 0 ? "" : s.slice(sp + 1);
  switch (tag) {
    case "bool":
      return rest === "true";
    case "int":
    case "float":
      return Number(rest);
    case "big":
      return BigInt(rest);
    case "text":
      return rest;
    case "bytes":
      return unhex(rest);
    case "none":
      return null;
    case "int16":
      return pg.int16(Number(rest));
    case "int32":
      return pg.int32(Number(rest));
    case "float32":
      return pg.float32(Number(rest));
    case "float64":
      return pg.float64(Number(rest));
    case "numeric":
      return pg.numeric(rest);
    case "uuid":
      return pg.uuid(rest);
    case "json":
      return pg.json(rest);
    case "date":
      return pg.date(rest);
    case "time":
      return pg.time(rest);
    case "timestamp":
      return pg.timestamp(rest);
    case "timestamptz":
      return pg.timestamptz(BigInt(rest));
  }
  throw new Error(`unknown native ${s}`);
}

test("param vectors: each parameter binds as the Rust SDK binds it", () => {
  const lines = vectors("param");
  assert(lines.length >= 20);
  for (const line of lines) {
    const [n, w] = line.split("|");
    assert.deepEqual(pg.toValue(native(n)), wire(w), line);
  }
  // undefined is NULL too; a Date is a timestamptz; a bigint past int8 is refused.
  assert.deepEqual(pg.toValue(undefined), { tag: "null" });
  assert.deepEqual(pg.toValue(new Date(1_763_125_500_123)), { tag: "timestamptz", val: 1_763_125_500_123_000n });
  assert.deepEqual(pg.json({ a: [1, 2] }), { tag: "json", val: '{"a":[1,2]}' });
  assert.throws(() => pg.toValue(2n ** 63n), RangeError);
});

test("value vectors: each value of a row reads as the Rust SDK reads it", () => {
  const lines = vectors("value");
  assert(lines.length >= 18);
  for (const line of lines) {
    const [w, cls, text] = line.split("|");
    const v = wire(w);
    const got = pg.fromValue(v);
    switch (cls) {
      case "null":
        assert.equal(got, null, line);
        break;
      case "bool":
        assert.equal(got, text === "true", line);
        break;
      case "int":
        if (v.tag === "int64" || v.tag === "timestamptz") assert.equal(got, BigInt(text), line);
        else assert.equal(got, Number(text), line);
        break;
      case "float":
        assert(typeof got === "number" && (Object.is(got, Number(text)) || got === Number(text)), line);
        break;
      case "text":
        assert.equal(got, text, line);
        break;
      case "bytes":
        assert(got instanceof Uint8Array && hex(got) === text, line);
        break;
      default:
        throw new Error(`unknown class ${cls}`);
    }
  }
});

test("rows vectors: a value by row and column name, the first of that name", () => {
  const lines = vectors("rows");
  assert(lines.length >= 6);
  for (const line of lines) {
    const [cols, rowsText, row, name, want] = line.split("|");
    reset();
    next.rows = {
      columns: cols.split(",").map((c) => {
        const [n, oid] = c.split(":");
        return { name: n, typeOid: Number(oid) };
      }),
      values: rowsText.split("/").map((r) => r.split(";").map(wire)),
    };
    const rows = pg.query("main", "SELECT");
    const got = pg.get(rows, Number(row), name);
    assert.deepEqual(got, want === "-" ? undefined : pg.fromValue(wire(want)), line);
    if (want !== "-") {
      const o = pg.objects(rows)[Number(row)];
      assert(Object.prototype.hasOwnProperty.call(o, name), line);
      assert.deepEqual(Object.getOwnPropertyDescriptor(o, name)?.value, got, line);
    }
  }
});

test("error vectors: each host error as the Rust SDK maps it", () => {
  const lines = vectors("error");
  assert(lines.length >= 18);
  for (const line of lines) {
    const [call, tag, text, sqlstate, statement, detail, kind, unknown, retry, display] = line.split("|");
    reset();
    next.error =
      tag === "sql"
        ? {
            tag: "sql",
            val: {
              sqlstate,
              message: text,
              detail: detail === "-" ? undefined : detail,
              statement: statement === "-" ? undefined : Number(statement),
            },
          }
        : { tag: "connect", val: text === "-" ? { tag } : { tag, val: text } };
    const run =
      call === "query"
        ? () => pg.query("main", "SELECT 1")
        : call === "exec"
          ? () => pg.exec("main", "DELETE FROM t")
          : () => pg.batch("main", [pg.execStmt("DELETE FROM t")]);
    assert.throws(run, (e: unknown) => {
      assert(e instanceof pg.PgError, line);
      assert.equal(e.kind, kind, line);
      assert.equal(e.known, kind, line);
      assert.equal(e.unknownOutcome, unknown === "yes", line);
      assert.equal(e.safeToRetry, retry === "yes", line);
      assert.equal(e.message, display, line);
      assert.equal(e.sqlstate, sqlstate === "-" ? undefined : sqlstate, line);
      assert.equal(e.statement, statement === "-" ? undefined : Number(statement), line);
      assert.equal(e.sqlDetail, detail === "-" ? undefined : detail, line);
      return true;
    });
  }
});

test("calls reach the host with their binding, values and options", () => {
  reset();
  next.changed = 3n;
  assert.equal(pg.exec("main", "UPDATE t SET a = $1", [1, "x"], { timeoutMs: 250 }), 3);
  assert.deepEqual(calls[0], {
    fn: "exec",
    binding: "main",
    sql: "UPDATE t SET a = $1",
    params: [{ tag: "int64", val: 1n }, { tag: "text", val: "x" }],
    options: { timeoutMs: 250 },
  });
  next.outcomes = [
    { tag: "changed", val: 1n },
    { tag: "rows", val: { columns: [{ name: "n", typeOid: 20 }], values: [[{ tag: "int64", val: 7n }]] } },
  ];
  const out = pg.batch("main", [pg.execStmt("INSERT", [null]), pg.queryStmt("SELECT")]);
  assert.deepEqual(out, [{ changed: 1 }, { columns: [{ name: "n", typeOid: 20 }], rows: [[7n]] }]);
  assert.deepEqual(calls[1].statements, [
    { sql: "INSERT", params: [{ tag: "null" }], rows: false },
    { sql: "SELECT", params: [], rows: true },
  ]);
  assert.deepEqual(calls[1].options, {});
  // An error that is not the host's passes through.
  assert.equal(pg.lifted("x", "query"), "x");
});
