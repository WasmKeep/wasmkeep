// An actor that keeps the whole main entry (every export, so nothing is
// shaken out): its component must import nothing from `wasmkeep:connect`,
// since `@wasmkeep/sdk` does not re-export the connector.
import * as sdk from "@wasmkeep/sdk";

export default sdk.defineActor({
  fetch() {
    return String(Object.keys(sdk).length);
  },
});
