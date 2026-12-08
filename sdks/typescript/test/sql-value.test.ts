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
