// `@wasmkeep/sdk/pg-transactions` over a stand-in host
// (test/pg-transactions-stub.ts).

import { test } from "node:test";
import assert from "node:assert/strict";
import * as pg from "../src/pg";
import * as pgTransactions from "../src/pg-transactions";
import { calls, next, reset } from "./pg-transactions-stub";

test("a transaction runs its statements, commits and lets go of its handle", () => {
  reset();
  const tx = pgTransactions.begin("main", { timeoutMs: 500 });
  next.changed = 1n;
  assert.equal(tx.exec("UPDATE accounts SET balance = balance - $1 WHERE id = $2", [5, "a"]), 1);
  next.rows = { columns: [{ name: "n", typeOid: 20 }], values: [[{ tag: "int64", val: 3n }]] };
  assert.deepEqual(tx.query("SELECT count(*) AS n FROM accounts").rows, [[3n]]);
  tx.commit();
  assert.deepEqual(
    calls.map((c) => c.fn),
    ["begin", "exec", "query", "commit", "drop"],
  );
  assert.deepEqual(calls[0], { fn: "begin", binding: "main", options: { timeoutMs: 500 } });
  assert.deepEqual(calls[1]?.params, [
    { tag: "int64", val: 5n },
    { tag: "text", val: "a" },
  ]);
  // Closed: a later call throws `not-allowed` and reaches no host.
  const e = assert.throws(() => tx.exec("SELECT 1"), (e: unknown) => e instanceof pg.PgError && e.kind === "not-allowed");
  void e;
  tx.close();
  assert.equal(calls.length, 5, "nothing more reached the host");
});

test("rollback, close and using let go of the handle once", () => {
  reset();
  const tx = pgTransactions.begin("main");
  tx.rollback();
  tx.close();
  assert.deepEqual(
    calls.map((c) => c.fn),
    ["begin", "rollback", "drop"],
  );
  reset();
  {
    using t = pgTransactions.begin("main");
    t.exec("INSERT INTO t VALUES (1)");
  }
  assert.deepEqual(
    calls.map((c) => c.fn),
    ["begin", "exec", "drop"],
  );
});

test("errors are PgErrors: a lost commit is an unknown outcome, a too-large answer keeps nothing", () => {
  reset();
  const tx = pgTransactions.begin("main");
  next.error = { tag: "connect", val: { tag: "too-large" } };
  const big = (() => {
    try {
      tx.query("SELECT repeat('x', 100000000)");
    } catch (e) {
      return e;
    }
  })() as pg.PgError;
  assert.equal(big.kind, "too-large");
  assert.equal(big.unknownOutcome, false);
  next.error = { tag: "connect", val: { tag: "unknown-outcome", val: "the answer to COMMIT was lost" } };
  const lost = (() => {
    try {
      tx.commit();
    } catch (e) {
      return e;
    }
  })() as pg.PgError;
  assert.equal(lost.kind, "unknown-outcome");
  assert.equal(lost.unknownOutcome, true);
  assert.equal(calls.at(-1)?.fn, "drop", "let go of even when commit throws");
  reset();
  next.error = { tag: "connect", val: { tag: "not-allowed", val: "connection main is read-only: a transaction is refused" } };
  assert.throws(
    () => pgTransactions.begin("main"),
    (e: unknown) => e instanceof pg.PgError && e.kind === "not-allowed" && !e.safeToRetry,
  );
});
