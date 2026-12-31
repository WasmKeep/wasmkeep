// The client of workflows, apart from what runs one (./workflow.ts): it needs nothing of
// an actor's own, so a front has it too (./front.ts).

import { callKnown } from "./call";
import { hex, lossy, toBytes } from "./wire";
import { decodeStatus, type Status } from "./workflow-wire";

export { type State, type Status } from "./workflow-wire";

const PREFIX = "/wasmkeep-workflow/v1";
const encoder = new TextEncoder();

/** What can go wrong talking to an instance. `kind`: `unknown` (never
 * started, or deleted after its retention), `finished` (no more events),
 * `call` (the call failed: it may or may not have been recorded; also a start
 * or a cancel whose `200` cannot be read: it was carried out),
 * `refused` (any other answer). */
export class WorkflowError extends Error {
  constructor(
    readonly kind: "unknown" | "finished" | "call" | "refused",
    message: string,
  ) {
    super(message);
    this.name = "WorkflowError";
  }
}

/** Starts and queries instances of one workflow class. */
export class Client {
  constructor(private readonly cls: string) {}

  private request(id: string, method: string, path: string, body: Uint8Array): Uint8Array {
    const r = callKnown(`${this.cls}/${id}`, method, path, [], body);
    if ("error" in r) throw new WorkflowError("call", r.error);
    switch (r.reply.status) {
      case 200:
        return r.reply.body;
      case 404:
        throw new WorkflowError("unknown", "no such workflow instance");
      case 409:
        throw new WorkflowError("finished", "the workflow instance has finished");
      default:
        throw new WorkflowError("refused", `refused (${r.reply.status}): ${lossy(r.reply.body)}`);
    }
  }

  private status_(body: Uint8Array): Status {
    const s = decodeStatus(body);
    if (!s) throw new WorkflowError("refused", "refused (200): malformed status");
    return s;
  }

  /** The status after a start or a cancel. The `200` says that it was carried
   * out, so one that cannot be read is no refusal. */
  private statusAfter(body: Uint8Array): Status {
    const s = decodeStatus(body);
    if (!s) throw new WorkflowError("call", "workflow answered 200: malformed status");
    return s;
  }

  /** Starts instance `id` with `input`, or returns its status if it
   * exists. It runs in its own event, soon after. */
  start(id: string, input: string | Uint8Array = new Uint8Array()): Status {
    return this.statusAfter(this.request(id, "POST", `${PREFIX}/start`, toBytes(input)));
  }

  /** The instance's status; `WorkflowError("unknown")` if there is none. */
  status(id: string): Status {
    return this.status_(this.request(id, "GET", `${PREFIX}/status`, new Uint8Array()));
  }

  /** Delivers event `name` with `payload`. An empty name, or one with a
   * newline, is refused (`WorkflowError("refused")`, status 400). */
  sendEvent(id: string, name: string, payload: string | Uint8Array = new Uint8Array()): void {
    this.request(id, "POST", `${PREFIX}/event?name=${hex(encoder.encode(name))}`, toBytes(payload));
  }

  /** Cancels the instance; returns its status. */
  cancel(id: string): Status {
    return this.statusAfter(this.request(id, "POST", `${PREFIX}/cancel`, new Uint8Array()));
  }
}
