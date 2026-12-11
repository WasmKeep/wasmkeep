// An actor that calls the Redis connector alone: its component imports
// `wasmkeep:connect/redis` and no `postgres`.
import { defineActor } from "@wasmkeep/sdk";
import { command } from "wasmkeep:connect/redis@0.1.0";

export default defineActor({
  fetch() {
    return String(command("main", [new TextEncoder().encode("PING")], {}).nodes.length);
  },
});
