import { test } from "node:test";
import assert from "node:assert/strict";
import { storage } from "../src/storage";
import { close, commits, install } from "./directory-storage-stub";

const INSERT = "INSERT INTO ops (seq, id) " +
  "SELECT COALESCE(MAX(seq), 0) + 1, ? FROM ops WHERE true " +
  "ON CONFLICT (id) DO UPDATE SET seq = seq";

function saveBatch(ids: string[]): void {
  storage.exec("BEGIN");
  try {
    for (const id of ids) storage.exec(INSERT, id);
    storage.execDurable("COMMIT");
  } catch (error) {
    try { storage.exec("ROLLBACK"); } catch { /* may have committed */ }
    throw error;
  }
}

test("one durable commit, stable results on retry and no partial list", () => {
  install(":memory:");
  try {
    storage.exec("CREATE TABLE ops (seq INTEGER NOT NULL UNIQUE, id TEXT NOT NULL UNIQUE CHECK(id <> ''))");
    saveBatch(["a", "b"]);
    assert.equal(commits, 1);
    saveBatch(["b", "a", "c"]);
    assert.equal(commits, 2);
    assert.throws(() => saveBatch(["d", ""]));
    assert.equal(commits, 2);
    const rows = storage.query("SELECT id, seq FROM ops ORDER BY seq");
    assert.deepEqual(rows.map(r => [r.id, r.seq]), [["a", 1], ["b", 2], ["c", 3]]);
  } finally {
    close();
  }
});
