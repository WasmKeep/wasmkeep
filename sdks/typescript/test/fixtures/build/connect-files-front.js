// A front that calls a connector and uses files: both packages.
import { defineFront } from "@wasmkeep/sdk/front";
import * as blobs from "@wasmkeep/sdk/blobs";
import * as pg from "@wasmkeep/sdk/pg";

export default defineFront({
  fetch() {
    return String(blobs.head("a") === undefined) + String(pg.exec("main", "SELECT 1"));
  },
});
