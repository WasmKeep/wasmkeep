/** Verify a raw webhook on the host. Deduplicate signed IDs in the app. */
import * as host from "wasmkeep:actor/webhook@0.2.0";
import { pairsOf, type HeadersInit } from "./headers";

export type Verified = host.Verified;
export type Reason = host.Reason;
export type Format = { format: "hex" | "timestamped"; header: string } | { format: "standard" };

export class WebhookError extends Error {
  constructor(readonly kind: Reason) {
    super(kind);
    this.name = "WebhookError";
  }
}

/** Use request.fields to preserve repeats. Tolerance is in seconds (default 300).
 * On WebhookError log only the kind and answer 401 without it. */
export function verify(
  body: Uint8Array,
  headers: HeadersInit,
  secrets: readonly string[],
  format: Format,
  tolerance?: number,
): Verified {
  if (tolerance !== undefined && (!Number.isInteger(tolerance) || tolerance < 0 || tolerance > 0xffffffff)) {
    throw new WebhookError("malformed");
  }
  if (!Array.isArray(secrets)) throw new WebhookError("bad-secret");
  const encoder = new TextEncoder();
  const fields: [string, Uint8Array][] = pairsOf(headers).map(([k, v]) => [k, encoder.encode(v)]);
  const scheme: host.Format = format.format === "standard"
    ? { tag: "standard" }
    : { tag: format.format, val: format.header };
  try {
    const signed = host.verify(body, fields, [...secrets], scheme, tolerance);
    // QuickJS represents an absent option as null.
    return { id: signed.id ?? undefined, timestamp: signed.timestamp ?? undefined };
  } catch (e) {
    const reason = (e as { payload?: Reason }).payload;
    if (reason === undefined) throw e;
    throw new WebhookError(reason);
  }
}
