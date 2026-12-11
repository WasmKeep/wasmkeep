// An actor that calls both connectors, without files.
import { defineActor } from "@wasmkeep/sdk";
import * as pg from "@wasmkeep/sdk/pg";
import * as redis from "@wasmkeep/sdk/redis";

export default defineActor({
  fetch() {
    const reply = redis.asString(redis.command("main", ["PING"]));
    return String(pg.exec("main", "SELECT 1")) + String(reply);
  },
});
