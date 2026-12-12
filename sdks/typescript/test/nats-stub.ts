// Stands in for `wasmkeep:connect/nats` under node (scripts/test.mjs maps
// the import here): records each call, and answers what a test set, or
// throws the host's error the way the engines do (an Error with the WIT
// `error` as its `payload`).

export interface Header {
  name: string;
  value: string;
}
export interface PublishOptions {
  timeoutMs?: number;
  jetstream: boolean;
}
export interface RequestOptions {
  timeoutMs?: number;
}
export interface Ack {
  stream: string;
  sequence: bigint;
  duplicate: boolean;
}
export interface Reply {
  headers: Header[];
  payload: Uint8Array;
}
export interface JetstreamError {
  code: number;
  errCode: number;
  description: string;
}

class HostError extends Error {
  constructor(readonly payload: unknown) {
    super("host error");
  }
}

/** The calls seen, last last. */
export const calls: {
  fn: string;
  binding: string;
  subject: string;
  headers: Header[];
  payload: Uint8Array;
  options: PublishOptions | RequestOptions;
}[] = [];
/** What the next call answers (or `error`: the payload it throws). */
export const next: { ack?: Ack | null; reply?: Reply; error?: unknown } = {};

export function reset(): void {
  calls.length = 0;
  for (const k of Object.keys(next)) delete (next as Record<string, unknown>)[k];
}

export function publish(binding: string, subject: string, headers: Header[], payload: Uint8Array, options: PublishOptions): Ack | undefined {
  calls.push({ fn: "publish", binding, subject, headers, payload, options });
  if (next.error !== undefined) throw new HostError(next.error);
  return next.ack ?? undefined;
}

export function request(binding: string, subject: string, headers: Header[], payload: Uint8Array, options: RequestOptions): Reply {
  calls.push({ fn: "request", binding, subject, headers, payload, options });
  if (next.error !== undefined) throw new HostError(next.error);
  return next.reply ?? { headers: [], payload: new Uint8Array() };
}
