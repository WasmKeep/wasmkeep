// A front that calls NATS and Redis: its component imports both
// connectors, and no `blobs`, `postgres` or `mysql`.
import { defineFront } from "@wasmkeep/sdk/front";
import * as nats from "@wasmkeep/sdk/nats";
import * as redis from "@wasmkeep/sdk/redis";

export default defineFront({
  fetch() {
    redis.command("cache", ["GET", "k"]);
    return nats.text(nats.request("events", "svc.echo", "hi"));
  },
});
