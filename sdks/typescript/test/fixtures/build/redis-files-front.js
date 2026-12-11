// A front that calls the Redis connector and uses files.
import { defineFront } from "@wasmkeep/sdk/front";
import * as blobs from "@wasmkeep/sdk/blobs";
import * as redis from "@wasmkeep/sdk/redis";

export default defineFront({
  fetch() {
    const reply = redis.asString(redis.command("main", ["PING"]));
    return String(blobs.head("a") === undefined) + String(reply);
  },
});
