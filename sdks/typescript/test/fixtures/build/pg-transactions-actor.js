// An actor that runs a PostgreSQL transaction across calls: its component
// imports `wasmkeep:connect/postgres-transactions`, and no other connector
// than the interface it uses.
import { defineActor } from "@wasmkeep/sdk";
import * as pgTransactions from "@wasmkeep/sdk/pg-transactions";

export default defineActor({
  fetch() {
    const tx = pgTransactions.begin("main");
    tx.exec("UPDATE t SET n = n + 1");
    tx.commit();
    return "ok";
  },
});
