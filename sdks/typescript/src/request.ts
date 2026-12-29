// Helpers that read a request, for actors and fronts alike (ADR 0023):
// who sent it, its host and its scheme, and the answer to a failed call.
// Pure: nothing here imports the host, so node's tests load it as is.

import { CallError } from "./errors";
import type { ActorAddress } from "./actors";
import { HeaderList, type HeadersInit } from "./headers";

export { HeaderList, type HeadersInit } from "./headers";

/** An incoming request. The path includes the query; in an actor it is
 * relative to the actor (`/actor/<class>/<name>` removed). */
export interface ActorRequest {
  method: string;
  path: string;
  /** By name in lower case; of a repeated header, the first value.
   * @deprecated Use `fields`: it finds a name in any case, and has every value. */
  headers: Record<string, string>;
  /** Every header in the order received, repeats included. */
  headerList?: [string, string][];
  /** The same with `get`, `getAll` (every `Set-Cookie`) and lookups without case. */
  fields?: HeaderList;
  /** The request's authority: the client's `Host` (see `host`). */
  authority?: string;
  /** The body, read on first use (up to the host's limit, 16 MiB). With
   * `limit`, `undefined` when the body is longer than `limit` bytes: at
   * most `limit + 1` bytes are read, whatever Content-Length says or
   * however the client chunks it, so check a size this way rather than
   * after reading it all. After a body found too large, `bytes()` and
   * `text()` without a limit (or with a larger one) throw. */
  bytes(): Uint8Array;
  bytes(limit: number): Uint8Array | undefined;
  /** The body as UTF-8; with `limit` (in bytes), as `bytes(limit)`. */
  text(): string;
  text(limit: number): string | undefined;
  json<T = unknown>(): T;
}

/** What a handler returns: a body (status 200), or a full response. */
export type ActorResponse =
  | string
  | Uint8Array
  | {
      status?: number;
      headers?: Record<string, string>;
      /** More headers, sent after `headers`, repeats and order kept: a record
       * (a list value is one header per value), pairs, or a {@link HeaderList}.
       * `headerList: [["set-cookie", "a=1"], ["set-cookie", "b=2"]]`. */
      headerList?: HeadersInit;
      body?: string | Uint8Array;
    };

/** A JSON response. */
export function json(value: unknown, status = 200): ActorResponse {
  return { status, headers: { "content-type": "application/json" }, body: JSON.stringify(value) };
}

/** Who sent a request, as the host says in `x-wasmkeep-caller`: the app's
 * front, another actor of the app, or a client (`outside`). */
export type Caller = { kind: "front" } | { kind: "actor"; address: ActorAddress } | { kind: "outside" };

/** The first value of header `name`, whatever its case. */
function first(req: ActorRequest, name: string): string | undefined {
  const lower = name.toLowerCase();
  if (req.fields) return req.fields.get(lower);
  if (req.headerList) return req.headerList.find(([n]) => n.toLowerCase() === lower)?.[1];
  return Object.entries(req.headers).find(([n]) => n.toLowerCase() === lower)?.[1];
}

function decodeName(s: string): string | undefined {
  if (/%(?![0-9a-fA-F]{2})/.test(s)) return undefined;
  try {
    const name = decodeURIComponent(s);
    // The host names no actor with a NUL, at which a C string would end.
    return name.includes("\0") ? undefined : name;
  } catch {
    return undefined;
  }
}

/** Reads an `x-wasmkeep-caller` value (`undefined`: the header is absent).
 * Only the host sets it: it removes any a client sends, to actors and to
 * the front, and any a guest sets on `actors.call`. A value is the front
 * only as exactly `<tenant>/_front/main`; a value the host never sends is
 * `outside`. */
export function parseCaller(value: string | undefined): Caller {
  if (value === undefined) return { kind: "outside" };
  const i = value.indexOf("/");
  const j = i < 0 ? -1 : value.indexOf("/", i + 1);
  if (i <= 0 || j < 0) return { kind: "outside" };
  const tenant = value.slice(0, i);
  const cls = value.slice(i + 1, j);
  const name = value.slice(j + 1);
  if (cls === "" || name === "") return { kind: "outside" };
  if (cls === "_front") return name === "main" ? { kind: "front" } : { kind: "outside" };
  if (cls !== "_jobs" && !/^[a-z]/.test(cls)) return { kind: "outside" };
  const decoded = decodeName(name);
  if (decoded === undefined) return { kind: "outside" };
  return { kind: "actor", address: { tenant, class: cls, name: decoded } };
}

/** Who sent `req`. In an actor:
 * `if (caller(req).kind !== "front") return { status: 403 }`. */
export function caller(req: ActorRequest): Caller {
  return parseCaller(first(req, "x-wasmkeep-caller"));
}

/** The request's authority: the client's `Host`, or the authority of an
 * absolute URI. Behind a proxy, the client's only if the proxy passes it
 * (nginx: `proxy_set_header Host $host`). The client chooses it and the
 * host does not validate it: escape it where it goes (HTML, JSON), and
 * check it against the names you serve before trusting it. */
export function host(req: ActorRequest): string | undefined {
  return req.authority;
}

/** `"https"` when the first `X-Forwarded-Proto` value is `https`, else
 * `"http"`. A client can send that header too: the answer is only as good
 * as the proxy in front of the node, which must replace it. Use it to build
 * links and redirects, never to decide what a request may do. */
export function scheme(req: ActorRequest): "http" | "https" {
  const v = first(req, "x-forwarded-proto");
  // Spaces and tabs alone: `trim` takes a byte order mark, and more, away.
  return v !== undefined && /^[ \t]*https[ \t]*$/i.test(v.split(",")[0]) ? "https" : "http";
}

/** The answer for a call that failed: `503` with `Retry-After: 1` for
 * `failed` and `timeout` (busy, overloaded or unreachable, or out of time:
 * retrying may work), `500` for the other kinds and anything that is not a
 * `CallError`. The body is generic: the detail is for the log, not the
 * client. */
export function unavailable(err: unknown): ActorResponse {
  if (err instanceof CallError && (err.kind === "failed" || err.kind === "timeout")) {
    return { status: 503, headers: { "retry-after": "1" }, body: "unavailable, retry\n" };
  }
  return { status: 500, body: "internal error\n" };
}

/** Whether `req`, received by the front, is a client's WebSocket upgrade,
 * which the front may hand to an actor with `handOff` (ADR 0027). The host
 * says so in `x-wasmkeep-upgrade`; a client cannot send that header. */
export function isWebSocket(req: ActorRequest): boolean {
  return first(req, "x-wasmkeep-upgrade") === "websocket";
}

/** Whether `req`, received by the front, is a channel's `sub` (ADR 0050):
 * a request the host built for one channel of a channel socket, which the
 * front decides on its own and may hand to an actor with `handOff`. Hand
 * a `sub` off only where you mean to: `isWebSocket` is false for it. */
export function isChannel(req: ActorRequest): boolean {
  return first(req, "x-wasmkeep-upgrade") === "channel";
}

/** Whether `req` is a client's handshake for a channel socket (ADR 0050),
 * which the front may accept with `acceptChannels`. */
export function isChannelHandshake(req: ActorRequest): boolean {
  return first(req, "x-wasmkeep-upgrade") === "channels";
}

/** The front's answer accepting a channel socket (ADR 0050): its `sub`s
 * may name `paths` (one to eight: exact, or a prefix ending in `/*`, as
 * rate-limit rules match), and each `sub` shows the front again the
 * handshake headers named in `keep` (at most eight; none by default).
 * Accepting authorises no actor: each `sub` comes to the front, which
 * decides it. Check the session and the `Origin` here, as for any socket
 * a browser opens with cookies; a kept cookie must be checked again at
 * each `sub`. Refuses (`400`) a request that is not a channel handshake. */
export function acceptChannels(req: ActorRequest, paths: string[], keep: string[] = []): ActorResponse {
  if (!isChannelHandshake(req)) {
    return { status: 400, body: "not a channel handshake\n" };
  }
  if (paths.length < 1 || paths.length > 8 || keep.length > 8) {
    throw new RangeError("one to eight paths and at most eight kept headers");
  }
  const headerList: [string, string][] = [["x-wasmkeep-channels", "v1"]];
  for (const p of paths) headerList.push(["x-wasmkeep-channels-path", p]);
  if (keep.length) headerList.push(["x-wasmkeep-channels-keep", keep.join(", ")]);
  return { status: 200, headerList, body: "" };
}

/** Percent-encodes every byte of the UTF-8 text but ASCII letters, digits
 * and `-._~`, as the host encodes names in `x-wasmkeep-caller`. */
export function encodeName(name: string): string {
  let out = "";
  for (const b of new TextEncoder().encode(name)) {
    const c = String.fromCharCode(b);
    out += /[A-Za-z0-9\-._~]/.test(c) ? c : "%" + b.toString(16).toUpperCase().padStart(2, "0");
  }
  return out;
}

/** The front's answer that hands the client's WebSocket to actor
 * `cls/name` (ADR 0027): the host opens the socket on that actor of the app
 * as an inside caller, so the class can be `internal`, and its
 * `websocket.open` receives `path` (starting with `/`, query included).
 * Return it only when `isWebSocket(req)`; to any other request the host
 * passes it on as a plain `426`. Check what you must (a token, the name)
 * first: the actor trusts the path when its class is `internal`. If the
 * actor refuses, the client gets `403` with the actor's error. The host
 * strips the `x-wasmkeep-` range from every outbound HTTP answer, so an
 * upstream's answer passed on cannot hand a socket off. */
export function handOff(cls: string, name: string, path: string): ActorResponse {
  return {
    status: 426,
    headers: {
      "content-type": "text/plain; charset=utf-8",
      "x-wasmkeep-handoff-class": cls,
      "x-wasmkeep-handoff-name": encodeName(name),
      "x-wasmkeep-handoff-path": path,
    },
    body: "websocket upgrade required\n",
  };
}
