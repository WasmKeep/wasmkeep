// One request to another actor for the `kv` and `queue` clients (the Rust
// SDK's `wire::call`). A failed call becomes a message, worded as in Rust:
// the call failing, not the callee's answer (that is in the status).

import * as wkActors from "wasmkeep:actor/actors@0.2.0";
import { lossy, outcomeUnknown } from "./wire";

export interface Reply {
  status: number;
  body: Uint8Array;
  /** The answer's headers (the host's `x-wasmkeep-outcome` among them). */
  headers?: [string, string][];
}

/** {@link call}, for the clients: `{ reply }` is the callee's own answer, or
 * the host's for a request that did not run. An answer of unknown outcome is
 * a call that failed, not the callee's refusal. */
export function callKnown(...request: Parameters<typeof call>): ReturnType<typeof call> {
  const r = call(...request);
  if ("error" in r || r.reply.status === 200 || !outcomeUnknown(r.reply.headers)) return r;
  return { error: `call to ${request[0]} answered ${r.reply.status} of unknown outcome: ${lossy(r.reply.body)}` };
}

/** `{ reply }` once the callee answered, or `{ error }` (text) if the call
 * failed. */
export function call(
  address: string,
  method: string,
  path: string,
  headers: [string, string][],
  body: Uint8Array,
): { reply: Reply } | { error: string } {
  let r: wkActors.Response;
  try {
    r = wkActors.call(address, { method, path, headers, body });
  } catch (e) {
    const p = (e as { payload?: { tag?: string; val?: string } }).payload;
    switch (p?.tag) {
      case "invalid-address":
        return { error: `invalid address ${address}: ${p.val ?? ""}` };
      case "reentrant":
        return { error: `call to ${address} would re-enter an actor already in this call chain` };
      case "too-large":
        return { error: `call to ${address}: body too large` };
      case "timeout":
        return { error: `call to ${address} timed out` };
      case "failed":
        return { error: `call to ${address} failed: ${p.val ?? ""}` };
      default:
        throw e;
    }
  }
  return { reply: { status: r.status, body: r.body, headers: r.headers } };
}
