// A front that calls MySQL and PostgreSQL and keeps files: its component
// imports both connectors and `blobs`, and no `redis`.
import { defineFront } from "@wasmkeep/sdk/front";
import * as blobs from "@wasmkeep/sdk/blobs";
import * as mysql from "@wasmkeep/sdk/mysql";
import * as pg from "@wasmkeep/sdk/pg";

export default defineFront({
  fetch() {
    blobs.head("x");
    pg.query("main", "SELECT 1");
    return String(mysql.query("other", "SELECT 1").rows.length);
  },
});
