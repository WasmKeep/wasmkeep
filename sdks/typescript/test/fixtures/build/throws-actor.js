// An actor whose module code throws, so the build fails.
import { defineActor } from "@wasmkeep/sdk";

if (globalThis) throw new Error("this actor fails to load");

export default defineActor({ fetch: () => "never" });
