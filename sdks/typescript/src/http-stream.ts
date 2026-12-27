/** Import this entry as http when the answer should arrive in groups. */
import * as host from "wasmkeep:actor/http-stream@0.2.0";
import { HeaderList, pairsOf } from "./headers";
import type { FetchOptions } from "./http";
import { FetchError } from "./url";

export type ServerEvent = host.ServerEvent;

export class StreamError extends FetchError {
  constructor({ kind, sent, bytesRead }: host.Failure) {
    super(`${kind} after ${bytesRead} bytes`, kind, sent);
    this.name = "StreamError";
    this.bytesRead = bytesRead;
  }
  readonly bytesRead: number;
}

function call<T>(run: () => T): T {
  try {
    return run();
  } catch (error) {
    const failure = (error as { payload?: host.Failure }).payload;
    if (!failure) throw error;
    throw new StreamError(failure);
  }
}

export class Answer {
  readonly status: number;
  readonly headers: HeaderList;
  private handle?: bigint;

  constructor(head: host.Head) {
    this.handle = head.handle;
    this.status = head.status;
    this.headers = new HeaderList(head.headers);
  }

  private next<T>(read: (id: bigint) => T | undefined): T | undefined {
    const id = this.handle;
    if (id === undefined) return;
    this.handle = undefined;
    const batch = call(() => read(id));
    if (batch == null) return;
    this.handle = id;
    return batch;
  }

  /** Empty means idle. Undefined means EOF. */
  read(): Uint8Array | undefined {
    return this.next(host.read);
  }

  /** One group of complete events. Empty means idle. */
  eventBatch(): ServerEvent[] | undefined {
    const batch = this.next(host.events);
    if (batch) for (const event of batch) event.retry ??= undefined;
    return batch;
  }

  *events(): IterableIterator<ServerEvent> {
    try {
      for (let batch; (batch = this.eventBatch()); ) yield* batch;
    } finally {
      this.close();
    }
  }

  close(): void {
    if (this.handle !== undefined) host.close(this.handle);
    this.handle = undefined;
  }
}

/** Wait for the response head. Exceeding limit fails the read. */
export function open(url: string, options: FetchOptions = {}): Answer {
  const { method = "GET", headers, body = "", timeoutMs = 0, limit = 0 } = options;
  if (![timeoutMs, limit].every(n => Number.isInteger(n) && n >= 0 && n <= 0xffffffff)) {
    throw new StreamError({ kind: "invalid-request", sent: "no", bytesRead: 0 });
  }
  const bytes = typeof body === "string" ? new TextEncoder().encode(body) : body;
  return new Answer(call(() => host.open(method, url, pairsOf(headers), bytes, timeoutMs, limit)));
}
