// The `wasi:http` handler plumbing shared by actors (./index.ts) and fronts
// (./front.ts): the incoming request as an `ActorRequest`, and a handler's
// `ActorResponse` written out.

import {
  Fields,
  IncomingBody,
  OutgoingBody,
  OutgoingResponse,
  ResponseOutparam,
  type IncomingRequest,
  httpErrorCode,
} from "wasi:http/types@0.2.12";
import { poll, type Pollable } from "wasi:io/poll@0.2.12";
import { Body, incomingSource, type BodySource } from "./body";
import type { ActorRequest, ActorResponse } from "./request";
import { HeaderList, fieldsToPairs, firstValues, responsePairs } from "./headers";
import { writeBody } from "./response-body";
import { dispose } from "./stream-error";

const encoder = new TextEncoder();
const decoder = new TextDecoder();

/** `request`'s body, as {@link Body} reads it: only the stream's `closed`
 * error ends it, and then only if the trailers say it ended well; any
 * other failure throws. The stream, then the body (its parent), are
 * released whether the body was read to its end or not: a resource left
 * open past the response makes the host fail the request once it ends
 * ("resource has children"), and discard the instance. */
function bodyOf(request: IncomingRequest): BodySource {
  const body = request.consume();
  return incomingSource({
    stream: body.stream(),
    finish: () => IncomingBody.finish(body),
    wait: (pollable) => void poll([pollable as Pollable]),
    codeOf: httpErrorCode,
  });
}

function methodName(m: ReturnType<IncomingRequest["method"]>): string {
  return m.tag === "other" ? m.val : m.tag.toUpperCase();
}

/** `request` as handlers see it. */
export function toRequest(request: IncomingRequest): ActorRequest {
  const body = new Body(() => bodyOf(request));
  function bytes(): Uint8Array;
  function bytes(limit: number): Uint8Array | undefined;
  function bytes(limit?: number): Uint8Array | undefined {
    return body.read(limit);
  }
  function text(): string;
  function text(limit: number): string | undefined;
  function text(limit?: number): string | undefined {
    const b = body.read(limit);
    return b === undefined ? undefined : decoder.decode(b);
  }
  // Released now (a copy of the request's, not its child): an engine that
  // drops handles only when its garbage collector runs would otherwise
  // keep one per request in the host's table.
  const fields = request.headers();
  const headerList = fieldsToPairs(fields.entries());
  dispose(fields);
  const req: ActorRequest = {
    method: methodName(request.method()),
    path: request.pathWithQuery() ?? "/",
    headers: firstValues(headerList),
    headerList,
    fields: new HeaderList(headerList),
    // `none` is `null` on QuickJS.
    authority: request.authority() ?? undefined,
    bytes,
    text,
    json: <T>() => JSON.parse(req.text()) as T,
  };
  return req;
}

/** Drops `request` once its response is written, for the same reason as
 * its headers in {@link toRequest}: a resident actor's host table would
 * otherwise grow by one request per event until its cap. */
export function release(request: IncomingRequest): void {
  dispose(request);
}

/** The headers of a response. One the host refuses (its name or its value
 * is not a header's) is left out, and logged without its value. */
function fieldsOf(pairs: [string, string][]): Fields {
  const list = pairs.map(([k, v]) => [k, encoder.encode(v)] as [string, Uint8Array]);
  try {
    return Fields.fromList(list);
  } catch {
    // Refused as a whole: again, one by one.
    const fields = new Fields();
    for (const [name, value] of list) {
      try {
        fields.append(name, value);
      } catch {
        console.error(`response header ${JSON.stringify(name)} left out: not a header's name or value`);
      }
    }
    return fields;
  }
}

/** Writes `response` to `out`. */
export function respond(out: ResponseOutparam, response: ActorResponse): void {
  // Bytes read from SQL on StarlingMonkey are Uint8Arrays of another realm
  // (not `instanceof Uint8Array` here): any typed-array view is a body.
  const r = typeof response === "string" || ArrayBuffer.isView(response) ? { body: response as string | Uint8Array } : response;
  const body = typeof r.body === "string" ? encoder.encode(r.body) : (r.body ?? new Uint8Array());
  const fields = fieldsOf(responsePairs(r.headers, "headerList" in r ? r.headerList : undefined));
  const outgoing = new OutgoingResponse(fields);
  outgoing.setStatusCode(r.status ?? 200);
  const outBody = outgoing.body();
  ResponseOutparam.set(out, { tag: "ok", val: outgoing });
  writeBody(outBody.write(), body, () => OutgoingBody.finish(outBody, undefined));
}
