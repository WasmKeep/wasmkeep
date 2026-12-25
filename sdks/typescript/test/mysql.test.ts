// `@wasmkeep/sdk/mysql` over a stand-in host (test/mysql-stub.ts).

import { test } from "node:test";
import assert from "node:assert/strict";
import * as mysql from "../src/mysql";
import { calls, next, reset } from "./mysql-stub";

test("parameters keep their type: signed, unsigned above 2^63 - 1, bytes, dates in UTC", () => {
  reset();
  mysql.query("main", "SELECT ?", [
    null,
    undefined,
    true,
    42,
    1.5,
    -(2n ** 63n),
    2n ** 64n - 1n,
    "héllo",
    new Uint8Array([0, 255]),
    new Date(Date.UTC(2026, 10, 14, 13, 5, 0, 250)),
    mysql.decimal("-12.50"),
    mysql.json({ a: [1, 2] }),
    mysql.time("-838:59:59"),
  ]);
  assert.deepEqual(calls[0].params, [
    { tag: "null" },
    { tag: "null" },
    { tag: "int64", val: 1n },
    { tag: "int64", val: 42n },
    { tag: "float64", val: 1.5 },
    { tag: "int64", val: -(2n ** 63n) },
    { tag: "uint64", val: 2n ** 64n - 1n },
    { tag: "text", val: "héllo" },
    { tag: "bytes", val: new Uint8Array([0, 255]) },
    { tag: "datetime", val: "2026-11-14T13:05:00.250" },
    { tag: "decimal", val: "-12.50" },
    { tag: "json", val: '{"a":[1,2]}' },
    { tag: "time", val: "-838:59:59" },
  ]);
  assert.throws(() => mysql.query("main", "SELECT ?", [2n ** 64n]), RangeError);
  assert.throws(() => mysql.uint64(-1), RangeError);
});

test("rows read back as plain values, objects by column name", () => {
  reset();
  next.rows = {
    columns: [
      { name: "id", typeCode: 8, flags: 32 },
      { name: "total", typeCode: 246, flags: 0 },
      { name: "note", typeCode: 253, flags: 0 },
    ],
    values: [[{ tag: "uint64", val: 7n }, { tag: "decimal", val: "12.50" }, { tag: "null" }]],
  };
  const rows = mysql.query("main", "SELECT id, total, note FROM orders");
  assert.deepEqual(rows.rows, [[7n, "12.50", null]]);
  assert.equal(mysql.get(rows, 0, "total"), "12.50");
  assert.deepEqual(mysql.objects(rows), [{ id: 7n, total: "12.50", note: null }]);
  assert.equal(rows.columns[0].flags, 32);
});

test("exec answers the rows matched and the id generated", () => {
  reset();
  next.changed = { rows: 1n, lastInsertId: 41n };
  assert.deepEqual(mysql.exec("main", "INSERT INTO t VALUES (?)", [1]), { rows: 1, changed: 1, lastInsertId: 41n });
  next.changed = { rows: 0n };
  assert.deepEqual(mysql.exec("main", "INSERT IGNORE INTO t VALUES (?)", [1]), { rows: 0, changed: 0 });
});

test("a batch answers one outcome per statement", () => {
  reset();
  next.outcomes = [
    { tag: "changed", val: { rows: 1n, lastInsertId: 3n } },
    { tag: "rows", val: { columns: [{ name: "n", typeCode: 8, flags: 0 }], values: [[{ tag: "int64", val: 1n }]] } },
  ];
  const out = mysql.batch("main", [mysql.execStmt("INSERT INTO t VALUES (?)", [1]), mysql.queryStmt("SELECT n FROM t")], {
    timeoutMs: 300,
  });
  assert.deepEqual(out[0], { changed: 1, lastInsertId: 3n });
  assert.deepEqual((out[1] as mysql.Rows).rows, [[1n]]);
  assert.deepEqual(calls[0].options, { timeoutMs: 300 });
  assert.equal(calls[0].statements?.[1].rows, true);
});

test("errors say what may have happened", () => {
  reset();
  next.error = { tag: "sql", val: { code: 1062, sqlstate: "23000", message: "Duplicate entry", statement: 1 } };
  const sql = (() => {
    try {
      mysql.batch("main", [mysql.execStmt("INSERT INTO t VALUES (1)")]);
    } catch (e) {
      return e as mysql.MysqlError;
    }
  })();
  assert(sql instanceof mysql.MysqlError);
  assert.equal(sql.kind, "sql");
  assert.equal(sql.code, 1062);
  assert.equal(sql.sqlstate, "23000");
  assert.equal(sql.statement, 1);
  assert.equal(sql.message, "sql 1062 (23000) at statement 1: Duplicate entry");
  for (const [tag, call, unknown, safe] of [
    ["too-large", "exec", true, false],
    ["too-large", "batch", false, false],
    ["timeout", "query", true, false],
    ["unavailable", "query", false, true],
  ] as const) {
    next.error = { tag: "connect", val: { tag, val: tag === "unavailable" ? "pool busy" : undefined } };
    let caught: mysql.MysqlError | undefined;
    try {
      if (call === "batch") mysql.batch("main", []);
      else if (call === "exec") mysql.exec("main", "DELETE FROM t");
      else mysql.query("main", "SELECT 1");
    } catch (e) {
      caught = e as mysql.MysqlError;
    }
    assert.equal(caught?.kind, tag);
    assert.equal(caught?.unknownOutcome, unknown, `${tag} after ${call}`);
    assert.equal(caught?.safeToRetry, safe, tag);
  }
});
