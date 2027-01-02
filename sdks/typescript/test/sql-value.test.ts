// SQL values: the actor's own `storage` (here over real SQLite) and the
// database client (`db.Client`) bind a value as the same SQL type, and
// read every column name, `__proto__` included, into object rows.

import { test } from "node:test";
import assert from "node:assert/strict";
import * as sqlite from "./directory-storage-stub";
import { install, type Request } from "./host-stub";
import { storage } from "../src/storage";
import { Client, objects } from "../src/db-client";
import { toValue } from "../src/db-wire";
import { fromSql, rowObject, sqlRows } from "../src/sql-value";
import type { Value } from "wasmkeep:actor/types@0.2.0";

const enc = new TextEncoder();
const dec = new TextDecoder();

// The input, then the SQL type both paths must bind it as.
const CASES: [unknown, string][] = [
  [2 ** 53 - 1, "integer"],
  [-(2 ** 53 - 1), "integer"],
  [2 ** 53, "real"],
  [-(2 ** 53), "real"],
  [1e20, "real"],
  [1e300, "real"],
  [1.5, "real"],
  [0, "integer"],
  [2n ** 53n, "integer"],
  [true, "integer"],
  ["x", "text"],
  [new Uint8Array([1]), "blob"],
  [null, "null"],
];

test("storage and db.Client bind a number as the same SQL type", () => {
  sqlite.use("sql-value-types");
  for (const [v, type] of CASES) {
    const local = storage.query("SELECT typeof(?1) AS t", v as never)[0].t;
    assert.equal(local, type, `storage binds ${String(v)}`);
    assert.equal(toValue(v as never).tag, type, `db.Client binds ${String(v)}`);
  }
});

test("a column named __proto__ is a field of the row", () => {
  sqlite.use("sql-value-proto");
  const [row] = storage.query('SELECT 1 AS a, 2 AS "__proto__", 3 AS b');
  assert.equal(Object.getPrototypeOf(row), Object.prototype);
  assert(Object.hasOwn(row, "__proto__"));
  assert.deepEqual(Object.keys(row), ["a", "__proto__", "b"]);
  assert.equal(row["__proto__"], 2);
  assert.equal(JSON.stringify(row), '{"a":1,"__proto__":2,"b":3}');

  install((_address: string, request: Request) => {
    assert(dec.decode(request.body).length > 0);
    const answer = { columns: ["__proto__", "n", "n"], rows: [["p", { integer: "1" }, "last"]] };
    return { status: 200, headers: [], body: enc.encode(JSON.stringify({ results: [answer] })) };
  });
  const [o] = objects(new Client("db/main").query("SELECT 1"));
  assert.equal(Object.getPrototypeOf(o), Object.prototype);
  assert(Object.hasOwn(o, "__proto__"));
  assert.deepEqual(Object.keys(o), ["__proto__", "n"]);
  assert.equal(o["__proto__"], "p");
  assert.equal(o.n, "last", "a repeated column keeps its last value");
});

test("an integer is a number up to 2^53 - 1 either way, and a bigint past it", () => {
  sqlite.use("sql-value-integers");
  const [row] = storage.query(
    "SELECT 9007199254740991 AS a, 9007199254740992 AS b, -9007199254740991 AS c, -9007199254740992 AS d, " +
      "9007199254740993 AS e, 9223372036854775807 AS f, -9223372036854775808 AS g, 0 AS h, -1 AS i",
  );
  assert.deepEqual(row, {
    a: 2 ** 53 - 1,
    b: 2n ** 53n,
    c: -(2 ** 53 - 1),
    d: -(2n ** 53n),
    e: 2n ** 53n + 1n,
    f: 2n ** 63n - 1n,
    g: -(2n ** 63n),
    h: 0,
    i: -1,
  });
  for (const [k, v] of Object.entries(row)) assert.equal(typeof v, "bdefg".includes(k) ? "bigint" : "number", k);
  // Every integer near the edges, as the comparison of bigints gave it.
  for (const edge of [2n ** 53n, -(2n ** 53n), 2n ** 63n - 1n, -(2n ** 63n), 0n, 2n ** 31n, 2n ** 32n]) {
    for (let d = -3n; d <= 3n; d++) {
      const v = edge + d;
      if (v > 2n ** 63n - 1n || v < -(2n ** 63n)) continue;
      const want = v >= BigInt(Number.MIN_SAFE_INTEGER) && v <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(v) : v;
      assert.equal(fromSql({ tag: "integer", val: v }), want, String(v));
    }
  }
});

test("NULL, a real, text, a blob, no rows and a repeated column", () => {
  sqlite.use("sql-value-kinds");
  const [row] = storage.query("SELECT NULL AS n, 1.5 AS r, 2.0 AS whole, 'h\u00e9 \u6f22 \ud83d\ude00' AS t, '' AS e, x'00ff10' AS b, x'' AS z");
  assert.equal(row.n, null);
  assert.equal(row.r, 1.5);
  assert.equal(row.whole, 2);
  assert.equal(row.t, "h\u00e9 \u6f22 \ud83d\ude00");
  assert.equal(row.e, "");
  assert(row.b instanceof Uint8Array);
  assert.deepEqual([...(row.b as Uint8Array)], [0, 255, 16]);
  assert(row.z instanceof Uint8Array);
  assert.equal((row.z as Uint8Array).length, 0);
  assert.deepEqual(Object.keys(row), ["n", "r", "whole", "t", "e", "b", "z"]);
  assert.deepEqual(storage.query("SELECT 1 AS a WHERE 0"), []);
  storage.exec("CREATE TABLE t (a, b)");
  assert.deepEqual(storage.query("SELECT a, b FROM t"), []);
  assert.equal(storage.exec("INSERT INTO t VALUES (?1, ?2), (?3, ?4)", 1, "x", null, new Uint8Array([7])), 2);
  assert.deepEqual(storage.query("SELECT a, b FROM t ORDER BY rowid"), [
    { a: 1, b: "x" },
    { a: null, b: new Uint8Array([7]) },
  ]);
  const [repeated] = storage.query("SELECT 1 AS n, 2 AS m, 3 AS n");
  assert.deepEqual(Object.keys(repeated), ["n", "m"]);
  assert.deepEqual(repeated, { n: 3, m: 2 });
});

test("rows are built as one row at a time was, whatever the columns", () => {
  const values: Value[][] = [
    [{ tag: "integer", val: 1n }, { tag: "text", val: "a" }, { tag: "null" }, { tag: "real", val: -0 }],
    [{ tag: "integer", val: 2n ** 60n }, { tag: "blob", val: new Uint8Array([1, 2]) }, { tag: "text", val: "" }, { tag: "real", val: NaN }],
  ];
  for (const columns of [
    ["a", "b", "c", "d"],
    ["a", "__proto__", "a", "__proto__"],
    ["__proto__", "constructor", "toString", "hasOwnProperty"],
    ["0", "b", "1", ""],
    ["x", "x", "x", "x"],
  ]) {
    const got = sqlRows(columns, values);
    const want = values.map((row) => rowObject(columns, row.map(fromSql)));
    assert.deepEqual(got, want, columns.join());
    for (let i = 0; i < got.length; i++) {
      assert.deepEqual(Object.keys(got[i]), Object.keys(want[i]), columns.join());
      assert.equal(Object.getPrototypeOf(got[i]), Object.prototype);
      for (const c of columns) assert(Object.hasOwn(got[i], c), c);
      assert.equal(JSON.stringify(got[i], (_k, v) => (typeof v === "bigint" ? `${v}n` : v)), JSON.stringify(want[i], (_k, v) => (typeof v === "bigint" ? `${v}n` : v)));
    }
  }
  assert.deepEqual(sqlRows(["a"], []), []);
  assert.deepEqual(sqlRows([], [[], []]), [{}, {}]);
});
