// An actor that calls the NATS connector alone: its component imports
// `wasmkeep:connect/nats` and no other connector.
import { defineActor } from "@wasmkeep/sdk";
import * as nats from "@wasmkeep/sdk/nats";

export default defineActor({
  fetch() {
    nats.publish("events", "orders.created", "1");
    return "ok";
  },
});
