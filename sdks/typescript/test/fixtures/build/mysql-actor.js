// An actor that calls the MySQL connector alone: its component imports
// `wasmkeep:connect/mysql` and no other connector.
import { defineActor } from "@wasmkeep/sdk";
import * as mysql from "@wasmkeep/sdk/mysql";

export default defineActor({
  fetch() {
    return String(mysql.query("main", "SELECT 1").rows.length);
  },
});
