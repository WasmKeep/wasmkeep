// One request to another actor for the `kv` and `queue` clients (the Rust
// SDK's `wire::call`). A failed call becomes a message, worded as in Rust:
// the call failing, not the callee's answer (that is in the status).

import * as wkActors from "wasmkeep:actor/actors@0.2.0";
import * as wkCalls from "wasmkeep:actor/calls@0.2.0";
import { own } from "./bytes";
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
  return known(request[0], call(...request));
}

function known(address: string, r: ReturnType<typeof call>): ReturnType<typeof call> {
  if ("error" in r || r.reply.status === 200 || !outcomeUnknown(r.reply.headers)) return r;
  return { error: `call to ${address} answered ${r.reply.status} of unknown outcome: ${lossy(r.reply.body)}` };
}

/** A GET of `path` from each actor (at most 16) at once: what
 * {@link callKnown} gives for each, in order. */
export function getMany(addresses: string[], path: string): ReturnType<typeof call>[] {
  const request = { method: "GET", path, headers: [], body: new Uint8Array() };
  return wkCalls.callMany(addresses.map((a) => [a, request])).map((r, i) => oneOfMany(addresses[i], r));
}

/** What {@link callKnown} would give for one entry of a `callMany`. */
export function oneOfMany(address: string, r: ReturnType<typeof wkCalls.callMany>[number]): ReturnType<typeof call> {
  if (r.tag === "ok") return known(address, { reply: { status: r.val.status, body: own(r.val.body), headers: r.val.headers } });
  return { error: failure(address, r.val) ?? `call to ${address} failed: ${r.val.tag}` };
}

/** A failed call's message, worded as in Rust; `undefined` for a case this
 * SDK does not know. */
function failure(address: string, e: { tag?: string; val?: string } | undefined): string | undefined {
  switch (e?.tag) {
    case "invalid-address":
      return `invalid address ${address}: ${e.val ?? ""}`;
    case "reentrant":
      return `call to ${address} would re-enter an actor already in this call chain`;
    case "too-large":
      return `call to ${address}: body too large`;
    case "timeout":
      return `call to ${address} timed out`;
    case "failed":
      return `call to ${address} failed: ${e.val ?? ""}`;
  }
  return undefined;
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
    const error = failure(address, (e as { payload?: { tag?: string; val?: string } }).payload);
    if (error === undefined) throw e;
    return { error };
  }
  return { reply: { status: r.status, body: own(r.body), headers: r.headers } };
}
