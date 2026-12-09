// An actor whose module code never returns, so componentization (which
// runs it to pre-initialize the engine) stalls until it is stopped.
import { defineActor } from "@wasmkeep/sdk";

while (globalThis) {
  // Never ends.
}

export default defineActor({ fetch: () => "never" });
