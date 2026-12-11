// An actor that calls both connectors and uses files: the full world.
import { defineActor } from "@wasmkeep/sdk";
import * as blobs from "@wasmkeep/sdk/blobs";
import * as pg from "@wasmkeep/sdk/pg";
import { command } from "wasmkeep:connect/redis@0.1.0";

export default defineActor({
  fetch() {
    const reply = command("main", [new TextEncoder().encode("PING")], {});
    return String(blobs.head("a") === undefined) + String(pg.exec("main", "SELECT 1")) + String(reply.nodes.length);
  },
});
