// An actor that calls a connector: its component imports `wasmkeep:connect`.
import { defineActor } from "@wasmkeep/sdk";
import * as pg from "@wasmkeep/sdk/pg";

export default defineActor({
  fetch() {
    return String(pg.exec("main", "SELECT 1"));
  },
});
