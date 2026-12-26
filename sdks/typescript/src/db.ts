/**
 * The client of a database kept by one actor (ADR 0029), like a Cloudflare D1
 * database: an actor whose SQLite database holds an app's tables, one writer,
 * run for the app's other actors and its front over `actors.call`. Its class is
 * the release's `db.wasm`, or one of your own in Rust.
 *
 * ```ts
 * import { db } from "@wasmkeep/sdk";
 *
 * const main = new db.Client("db/main", {
 *   migrations: ["CREATE TABLE todos (id INTEGER PRIMARY KEY, text TEXT NOT NULL)"],
 * });
 * main.exec("INSERT INTO todos (text) VALUES (?1)", ["buy milk"]);
 * const { columns, rows } = main.query("SELECT id, text FROM todos");
 * ```
 *
 * **SQL comes from your code, never from a client.** The database runs whatever
 * SQL the app's actors and front send. Never pass SQL text from an HTTP request
 * to a `Client`, and bind every value as a parameter (`?1`), never by formatting
 * it into the SQL.
 *
 * @module
 */

import { goneAll } from "./gone";

export { Client, objects, type ClientOptions } from "./db-client";
export { DbError, type Outcome, type Param, type Rows, type SqlErrorKind, type SqlValue, type Statement } from "./db-wire";

/** Went in 0.22: deploy the release's `db.wasm` as this class, and give the
 * migrations to `Client`. `limits` and `allow` are its configuration. */
export const [define, handle, migrate, MigrationError, controlsTransaction] = goneAll(
  "The class of a database in TypeScript (`db.define`, `db.handle`, `db.migrate`)",
  "0.22",
  "deploy the release's `db.wasm` as this class, and give the migrations to the client: `new db.Client(address, { migrations })`",
);
