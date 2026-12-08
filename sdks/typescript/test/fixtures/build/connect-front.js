// A front that calls a connector.
import { defineFront } from "@wasmkeep/sdk/front";
import * as pg from "@wasmkeep/sdk/pg";

export default defineFront({
  fetch() {
    return String(pg.exec("main", "SELECT 1"));
  },
});
