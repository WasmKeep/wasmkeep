// TypeScript's own database class, deprecated in 0.21: a release has it in Rust (`db.wasm`).
// The schema and the limits of examples/db/database, so that either answers either app.
import { db } from "@wasmkeep/sdk";

export default db.define({
  // The schema, in order. Append to it; never edit an applied entry.
  migrations: [
    "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL UNIQUE)",
    "CREATE TABLE vals (k TEXT PRIMARY KEY, v)",
    "CREATE TABLE tags (note INTEGER NOT NULL REFERENCES notes (id) DEFERRABLE INITIALLY DEFERRED, tag TEXT NOT NULL)",
  ],
  limits: {
    maxRequestBytes: 64 * 1024,
    maxStatements: 10,
    maxSqlBytes: 4096,
    maxParams: 8,
    maxResponseBytes: 64 * 1024,
  },
});
