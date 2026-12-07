// An actor that calls a connector and uses files: both packages.
import { defineActor } from "@wasmkeep/sdk";
import * as blobs from "@wasmkeep/sdk/blobs";
import * as pg from "@wasmkeep/sdk/pg";

export default defineActor({
  fetch() {
    return String(blobs.head("a") === undefined) + String(pg.exec("main", "SELECT 1"));
  },
});
