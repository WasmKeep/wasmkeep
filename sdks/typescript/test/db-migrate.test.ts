// The migrations that a client brings, against the vectors that every SDK reads
// (crates/wasmkeep-sdk/src/db/migrate-vectors.txt), and the client's calls.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { Client } from "../src/db-client";
import { DbError, decodeMigrated, encodeNamed, migrateCallFailed, named } from "../src/db-wire";
import { install } from "./host-stub";

const enc = new TextEncoder(), dec = new TextDecoder("utf-8", { ignoreBOM: true });
const list = (hex: string) =>
  hex === "-" ? [] : hex.split(",").map((h) => dec.decode(Uint8Array.from(h.match(/../g) ?? [], (b) => parseInt(b, 16))));
const said = (f: () => unknown) => {
  try {
    return `applied ${f()}`;
  } catch (e) {
    assert(e instanceof DbError);
    return `error ${e.message}`;
  }
};

test("the wire of migrations is the one of every SDK", () => {
  const text = readFileSync("../../crates/wasmkeep-sdk/src/db/migrate-vectors.txt", "utf8");
  let seen = 0;
  for (const line of text.split("\n").filter((l) => l !== "" && !l.startsWith("#"))) {
    seen++;
    const [what, a, b, c] = line.split("|");
    if (what === "digest") assert.equal(named(list(a))?.digest, b, line);
    else if (what === "request") assert.equal(encodeNamed([{ sql: a }], named(list(b))), c, line);
    else if (what === "list") assert.equal(JSON.stringify({ migrations: list(a) }), b, line);
    else if (what === "migrated") assert.equal(said(() => decodeMigrated(Number(a), enc.encode(b))), c, line);
    else if (what === "unknown") assert.equal(migrateCallFailed(a).message, b, line);
    else assert(false, line);
  }
  assert(seen >= 20);
});

/** A database with this many answers, in order; the paths that were asked. */
function answers(...replies: [number, unknown][]): string[] {
  const asked: string[] = [];
  install((_address, r) => {
    asked.push(r.path.split("/").at(-1)!);
    const [status, body] = replies.shift()!;
    return { status, headers: [], body: enc.encode(JSON.stringify(body)) };
  });
  return asked;
}
const first: [number, unknown] = [409, { error: "migrate-first", message: "0 migrations are applied" }];
const client = () => new Client("db/main", { migrations: ["CREATE TABLE t (x)"] });

test("a database that is behind gets the list, then the same request, once", () => {
  let asked = answers(first, [200, { applied: 1, count: 1 }], [200, { results: [{ changes: 1 }] }]);
  assert.equal(client().exec("INSERT INTO t VALUES (1)"), 1);
  assert.deepEqual(asked, ["write", "migrate", "write"]);
  asked = answers(first, [200, { applied: 0, count: 1 }], first);
  assert.throws(() => client().query("SELECT 1"), /database answered 409: 0 migrations are applied/);
  assert.deepEqual(asked, ["read", "migrate", "read"]);
});

test("a migration that failed is the answer, and the request is not sent again", () => {
  const asked = answers(first, [409, { error: "migration-failed", statement: 0, message: "migration 0 (from 0) failed" }]);
  assert.throws(() => client().query("SELECT 1"), /migration 0 \(from 0\) failed/);
  assert.deepEqual(asked, ["read", "migrate"]);
});

test("a class of before migrations in the client is named, with its own words", () => {
  answers([400, { error: "bad-request", message: "expected only statements" }]);
  assert.throws(() => client().query("SELECT 1"), /expected only statements \(a database class that is older/);
  answers([400, { error: "bad-request", message: "expected only statements" }]);
  assert.throws(() => new Client("db/main").query("SELECT 1"), /answered 400: expected only statements$/);
});
