// An actor that calls the Redis connector alone: its component imports
// `wasmkeep:connect/redis` and no `postgres`.
import { defineActor } from "@wasmkeep/sdk";
import * as redis from "@wasmkeep/sdk/redis";

export default defineActor({
  fetch() {
    return String(redis.asString(redis.command("main", ["PING"])));
  },
});
