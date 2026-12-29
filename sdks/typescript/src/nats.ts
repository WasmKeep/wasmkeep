/**
 * NATS through a binding the app declares (ADR 0032): `publish` a message,
 * or send a `request` and wait for its first reply, on a connection the
 * node keeps in a pool. The guest names the binding (`[connections.events]`
 * with `kind = "nats"` in `wasmkeep.toml`); the node holds the URL and its
 * credentials, and never hands them to the guest. There is no subscribe:
 * an actor cannot be woken by a message.
 *
 * ```ts
 * import * as nats from "@wasmkeep/sdk/nats";
 *
 * // Core NATS: returns once the server has the message.
 * nats.publish("events", "orders.created", JSON.stringify({ id: 42 }));
 *
 * // Into a JetStream stream, keyed by the caller's request: sent again
 * // after an unknown outcome, the stream keeps it once.
 * const ack = nats.publishToStream("events", "orders.created", JSON.stringify({ id: 42 }), {
 *   headers: { "Nats-Msg-Id": key },
 * });
 *
 * // A service's answer.
 * const reply = nats.request("events", "pricing.quote", "sku-1");
 * const price = nats.text(reply);
 * ```
 *
 * `safeToRetry` covers `unavailable` and `no-responders`. For the latter, retry
 * only if your services never send a bare 503. `unknownOutcome` means
 * the message may have been delivered or kept (`timeout`,
 * `unknown-outcome`, and `too-large` on a reply). The host never sends a
 * message twice: a retry is the caller's, and a publish into a stream
 * retried after an unknown outcome carries a `Nats-Msg-Id` header so the
 * stream keeps it once (within its duplicate window).
 *
 * A module of its own, never re-exported by `@wasmkeep/sdk` or
 * `@wasmkeep/sdk/front`: a component that does not import it imports no
 * `wasmkeep:connect/nats`. One that does is deployed only once every node
 * of the app carries the NATS connector.
 *
 * @module
 */

import * as wk from "wasmkeep:connect/nats@0.1.0";
import { own } from "./bytes";

/** A message's body: text (sent as UTF-8) or bytes. */
export type Payload = string | Uint8Array;

/** Headers: an object (one value each) or a list of pairs (a name may
 * come more than once). */
export type Headers = Record<string, string> | readonly (readonly [string, string])[];

/** A JetStream stream's acknowledgement: the stream, the message's
 * sequence in it, and whether the stream already held a message with its
 * `Nats-Msg-Id` (and kept the earlier one). */
export interface Ack {
  stream: string;
  sequence: bigint;
  duplicate: boolean;
}

/** A reply: its headers, in order, and its body. */
export interface Reply {
  headers: [string, string][];
  payload: Uint8Array;
}

/** What a call takes. */
export interface Options {
  /** Milliseconds; default 2,000, never past the event's deadline. */
  timeoutMs?: number;
  headers?: Headers;
}

/** The kinds of {@link NatsError}. */
export const NATS_ERROR_KINDS = [
  "server",
  "no-responders",
  "jetstream",
  "not-allowed",
  "unavailable",
  "timeout",
  "unknown-outcome",
  "too-large",
] as const;

/** One of {@link NATS_ERROR_KINDS}. */
export type NatsErrorKind = (typeof NATS_ERROR_KINDS)[number];

type Call = "publish" | "request";

/** Why a call failed (ADR 0032, section 10).
 * - `server`: the server's permissions refused the message (`publishing
 *   to "orders" is refused by the server's permissions`, the node's text);
 * - `no-responders` is a bare 503. A service can send the same status
 *   after acting on a request.
 * - `jetstream`: the stream refused the message and did not keep it
 *   (`code`, `errCode`: `10071` for a wrong last sequence);
 * - `not-allowed`: the binding does not exist, this class is not listed,
 *   it has no URL, or the subject or a header was refused before anything
 *   was sent (`$SYS.`, `_INBOX.`, a wildcard);
 * - `unavailable`: nothing was sent (`pool busy`, `node busy`, `not held`,
 *   the connect failed): safe to retry;
 * - `timeout`: no answer in time after the message was sent: an unknown
 *   outcome;
 * - `unknown-outcome`: the connection broke once the message may have left;
 * - `too-large`: the message passed the server's largest payload or the
 *   request cap (nothing sent), or a request's reply passed the binding's
 *   caps (the request went: `unknownOutcome`).
 *
 * `kind` is a `string`, so that a kind from a newer host passes through;
 * `known` narrows it. */
export class NatsError extends Error {
  /** For `jetstream`: the status code and JetStream's own code. */
  readonly code?: number;
  readonly errCode?: number;

  constructor(
    readonly kind: string,
    /** The host's text (for `server` and `jetstream`, the server's). */
    readonly detail: string,
    /** The message may have been delivered or kept: send it again only if
     * it is keyed. */
    readonly unknownOutcome: boolean,
    extra: { code?: number; errCode?: number } = {},
  ) {
    super(describe(kind, detail, unknownOutcome, extra));
    this.name = "NatsError";
    if (extra.code !== undefined) this.code = extra.code;
    if (extra.errCode !== undefined) this.errCode = extra.errCode;
  }

  /** True for unavailable and no responders. For no responders, retry
   * only if your services never send a bare 503 themselves. */
  get safeToRetry(): boolean {
    return this.kind === "unavailable" || this.kind === "no-responders";
  }

  /** `kind` when it is one of {@link NATS_ERROR_KINDS}, else `undefined`. */
  get known(): NatsErrorKind | undefined {
    return (NATS_ERROR_KINDS as readonly string[]).includes(this.kind) ? (this.kind as NatsErrorKind) : undefined;
  }
}

function describe(kind: string, detail: string, unknown: boolean, extra: { code?: number; errCode?: number }): string {
  switch (kind) {
    case "server":
      return `server: ${detail}`;
    case "no-responders":
      return "no responders: retry only if your services never send a bare 503";
    case "jetstream":
      return `jetstream ${extra.code} (${extra.errCode}): ${detail}`;
    case "not-allowed":
      return `not allowed: ${detail}`;
    case "unavailable":
      return `unavailable: ${detail}`;
    case "timeout":
      return "timeout: the message may have been delivered";
    case "unknown-outcome":
      return `unknown outcome: ${detail}`;
    case "too-large":
      return unknown ? "too large: the request may have been delivered" : "too large: nothing was sent";
    default:
      return detail ? `${kind}: ${detail}` : kind;
  }
}

/** A host error (`payload`: the WIT `error`) as a {@link NatsError};
 * anything else as it is. Exported for the tests. */
export function lifted(e: unknown, call: Call): unknown {
  const p = (e as { payload?: { tag?: unknown; val?: unknown } }).payload;
  if (!p || typeof p.tag !== "string") return e;
  if (p.tag === "server") return new NatsError("server", String(p.val ?? ""), false);
  if (p.tag === "no-responders") return new NatsError("no-responders", "", false);
  if (p.tag === "jetstream") {
    const j = p.val as wk.JetstreamError;
    return new NatsError("jetstream", j.description, false, { code: Number(j.code), errCode: Number(j.errCode) });
  }
  const c = (p.tag === "connect" ? p.val : p) as { tag?: unknown; val?: unknown } | undefined;
  if (!c || typeof c.tag !== "string") return e;
  const text = typeof c.val === "string" ? c.val : "";
  const unknown = c.tag === "timeout" || c.tag === "unknown-outcome" || (c.tag === "too-large" && call === "request");
  return new NatsError(c.tag, text, unknown);
}

function host<T>(call: Call, f: () => T): T {
  try {
    return f();
  } catch (e) {
    throw lifted(e, call);
  }
}

const encoder = new TextEncoder();

function bytes(p: Payload): Uint8Array {
  if (typeof p === "string") return encoder.encode(p);
  // Any realm's bytes.
  return new Uint8Array(p.buffer, p.byteOffset, p.byteLength);
}

/** Headers as the host takes them. Exported for the tests. */
export function toHeaders(h: Headers | undefined): wk.Header[] {
  if (h === undefined) return [];
  const pairs: readonly (readonly [string, string])[] = Array.isArray(h)
    ? (h as readonly (readonly [string, string])[])
    : Object.entries(h as Record<string, string>);
  return pairs.map(([name, value]) => ({ name, value }));
}

/** Publishes `payload` on `subject`: returns once the server has the
 * message, which says nothing of a JetStream stream (see
 * {@link publishToStream}). Throws a {@link NatsError}. */
export function publish(binding: string, subject: string, payload: Payload, options: Options = {}): void {
  const body = bytes(payload);
  const wire: wk.PublishOptions = { jetstream: false, ...timeout(options) };
  host("publish", () => wk.publish(binding, subject, toHeaders(options.headers), body, wire));
}

/** Publishes into the JetStream stream that holds `subject`, and returns
 * its acknowledgement. No stream for the subject is `no-responders`.
 * Throws a {@link NatsError}. */
export function publishToStream(binding: string, subject: string, payload: Payload, options: Options = {}): Ack {
  const body = bytes(payload);
  const wire: wk.PublishOptions = { jetstream: true, ...timeout(options) };
  const ack = host("publish", () => wk.publish(binding, subject, toHeaders(options.headers), body, wire));
  // `none` is `undefined` on one engine and `null` on the other.
  if (ack === undefined || ack === null) {
    throw new NatsError("unknown-outcome", "the stream's acknowledgement is missing", true);
  }
  return { stream: ack.stream, sequence: BigInt(ack.sequence), duplicate: ack.duplicate };
}

/** Sends `payload` on `subject` with a reply subject the node owns, and
 * returns the first reply. Nobody listening is `no-responders`; no reply
 * in time is `timeout`. Throws a {@link NatsError}. */
export function request(binding: string, subject: string, payload: Payload, options: Options = {}): Reply {
  const body = bytes(payload);
  const wire: wk.RequestOptions = timeout(options);
  const reply = host("request", () => wk.request(binding, subject, toHeaders(options.headers), body, wire));
  return { headers: reply.headers.map((h) => [h.name, h.value]), payload: own(reply.payload) };
}

/** A reply's body as UTF-8 text. */
export function text(reply: Reply): string {
  return new TextDecoder("utf-8", { ignoreBOM: true }).decode(reply.payload);
}

/** The first value of a reply's header `name` (compared without case). */
export function header(reply: Reply, name: string): string | undefined {
  const lower = name.toLowerCase();
  return reply.headers.find(([n]) => n.toLowerCase() === lower)?.[1];
}

function timeout(o: Options): { timeoutMs?: number } {
  return o.timeoutMs === undefined ? {} : { timeoutMs: o.timeoutMs };
}
