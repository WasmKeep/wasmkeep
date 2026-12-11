// An actor that calls both connectors and uses files: the full world.
import { defineActor } from "@wasmkeep/sdk";
import * as blobs from "@wasmkeep/sdk/blobs";
import * as pg from "@wasmkeep/sdk/pg";
import * as redis from "@wasmkeep/sdk/redis";

export default defineActor({
  fetch() {
    const reply = redis.asString(redis.command("main", ["PING"]));
    return String(blobs.head("a") === undefined) + String(pg.exec("main", "SELECT 1")) + String(reply);
  },
});
