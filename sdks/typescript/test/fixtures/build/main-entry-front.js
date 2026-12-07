// A front that keeps the whole front entry: its component must import
// nothing from `wasmkeep:connect`.
import * as front from "@wasmkeep/sdk/front";

export default front.defineFront({
  fetch() {
    return String(Object.keys(front).length);
  },
});
