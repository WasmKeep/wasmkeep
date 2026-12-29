// The caller makes its input here so that only the actor and SQL limits apply.
import { actors, defineActor, workflow } from "../../../../../sdks/typescript/src/index";

const runner = workflow.define((_, input) => `${input.length}:${input[input.length - 1]}`);

export default defineActor({
  ...runner,
  fetch(req) {
    if (req.path.startsWith("/probe/")) {
      const [, , target, id, size] = req.path.split("/");
      const body = new Uint8Array(Number(size));
      body[body.length - 1] = 122;
      const r = actors.call(`${target}/${id}`, { method: "POST", path: "/wasmkeep-workflow/v1/start", body });
      return String(r.status);
    }
    return runner.fetch!(req);
  },
});
