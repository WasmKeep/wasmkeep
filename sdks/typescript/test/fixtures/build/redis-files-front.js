// A front that calls the Redis connector and uses files.
import { defineFront } from "@wasmkeep/sdk/front";
import * as blobs from "@wasmkeep/sdk/blobs";
import { command } from "wasmkeep:connect/redis@0.1.0";

export default defineFront({
  fetch() {
    const reply = command("main", [new TextEncoder().encode("PING")], {});
    return String(blobs.head("a") === undefined) + String(reply.nodes.length);
  },
});
