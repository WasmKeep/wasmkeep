import { defineFront } from "@wasmkeep/sdk/front";
import * as webhook from "@wasmkeep/sdk/webhook";

export default defineFront({
  fetch(request) {
    const signed = webhook.verify(request.bytes(), request.fields, ["test-only"], { format: "standard" });
    return signed.id;
  },
});
