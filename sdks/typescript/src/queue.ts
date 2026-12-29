/**
 * Queues with at-least-once delivery, built from one actor (ADR 0015): the
 * producer and consumer side.
 *
 * A queue is an actor whose SQLite table holds its messages: the Rust SDK's
 * queue, deployed from `examples/jobs/queue` (its settings, such as the push
 * consumer, are code in that class). This module speaks its protocol
 * (`/wasmkeep-queue/v1`) over `actors.call`:
 *
 * - producers `send` (returns once the message is durable);
 * - pull consumers `lease` a batch, then `ack` or `retry` each message;
 * - push consumers answer deliveries with `handleDelivery`.
 *
 * A message may be delivered more than once (a lost ack, a lease that ran
 * out, a failover), with the same `id`: record the ids you handled when a
 * duplicate would matter.
 *
 * ```ts
 * import { defineActor, queue } from "@wasmkeep/sdk";
 *
 * const jobs = new queue.Client("queue/jobs");
 *
 * export default defineActor({
 *   fetch(req) {
 *     if (queue.isDelivery(req)) return queue.handleDelivery(req, (_queue, m) => "ack");
 *     jobs.send("resize 42"); // calls run in an event, never at module level
 *     return "ok\n";
 *   },
 * });
 * ```
 *
 * @module
 */

import { callKnown } from "./call";
import {
  type DeadLetter,
  type Message,
  type Outcome,
  type Settlement,
  type Stats,
  compareBytes,
  decodeCounts,
  encodeCounts,
  decodeDead,
  decodeMessages,
  encodeBodies,
  encodeSettlements,
  exactAll,
  header,
  lossy,
  toBytes,
  toU32,
  toU64,
} from "./wire";
import type { ActorRequest, ActorResponse } from "./index";

export type { DeadLetter, Message, Outcome, Settlement, Stats } from "./wire";

const PREFIX = "/wasmkeep-queue/v1";
/** The path a push delivery arrives on, at the consumer. */
export const DELIVER_PATH = "/wasmkeep-queue/v1/deliver";
const DELAY = "x-wasmkeep-queue-delay-ms";
/** Messages one send may carry. */
export const MAX_BATCH = 1000;

/** Why a queue operation failed, as `kind`:
 *
 * - `storage`: the queue's database refused the operation;
 * - `call`: the call to the queue failed, or the host answered that the
 *   request may have run. For a send, the message may or
 *   may not be queued;
 * - `refused`: the queue answered with an unexpected `status`. */
export class QueueError extends Error {
  readonly kind: "storage" | "call" | "refused";
  /** The queue's status, for `refused`. */
  readonly status?: number;
  /** The detail: the call's error, or the queue's answer. */
  readonly detail: string;

  constructor(kind: QueueError["kind"], detail: string, status?: number) {
    super(kind === "storage" ? `storage: ${detail}` : kind === "call" ? detail : `queue answered ${status}: ${detail}`);
    this.name = "QueueError";
    this.kind = kind;
    this.detail = detail;
    if (status !== undefined) this.status = status;
  }
}

function badMutation(): QueueError {
  return new QueueError("call", "queue answered 200: malformed reply from queue", 200);
}

function badReply(): QueueError {
  return new QueueError("refused", "malformed reply from queue", 200);
}

/** What a class before 0.27 answers to what 0.27 added, to the byte. */
const OLDER = new TextEncoder().encode("not a queue operation\n");
const BEFORE_027 = "the queue's class is built with an SDK before 0.27, which cannot do this: build it again and deploy it";

/** Reaches one queue actor. */
export class Client {
  /** The queue at `address` (`class/name`). */
  constructor(readonly address: string) {}

  /** `since027`: an operation that 0.27 added, which an older class answers with a 404 of its own. */
  private call(method: string, path: string, headers: [string, string][], body: Uint8Array, since027 = false): Uint8Array {
    const r = callKnown(this.address, method, path, headers, body);
    if ("error" in r) throw new QueueError("call", r.error);
    if (r.reply.status !== 200) {
      const { status, body } = r.reply;
      const older = since027 && status === 404 && compareBytes(body, OLDER) === 0;
      const error = new QueueError("refused", older ? BEFORE_027 : lossy(body), status);
      if (method === "GET" || [400, 403, 404, 405, 413, 501, 503].includes(status)) throw error;
      throw new QueueError("call", error.message, status);
    }
    return r.reply.body;
  }

  /** Queues `body`; returns its id once it is durable. */
  send(body: string | Uint8Array): number {
    return this.sendDelayed(body, 0);
  }

  /** Queues `body`, visible after `delayMs`. */
  sendDelayed(body: string | Uint8Array, delayMs: number): number {
    const [id] = this.sendBatchDelayed([body], delayMs);
    if (id === undefined) throw badMutation();
    return id;
  }

  /** Queues several messages (at most `MAX_BATCH`) in one durable write;
   * returns their ids in order. All or none are queued. */
  sendBatch(bodies: (string | Uint8Array)[]): number[] {
    return this.sendBatchDelayed(bodies, 0);
  }

  private sendBatchDelayed(bodies: (string | Uint8Array)[], delayMs: number): number[] {
    const headers: [string, string][] = [[DELAY, toU64(delayMs).toString()]];
    const reply = this.call("POST", `${PREFIX}/send`, headers, encodeBodies(bodies.map(toBytes)));
    const counts = decodeCounts(reply);
    const ids = counts && exactAll(counts);
    if (ids === undefined || ids.length !== bodies.length || ids.includes(0)) throw badMutation();
    return ids;
  }

  /** Leases up to `max` visible messages for `visibilityMs`. */
  lease(max: number, visibilityMs: number): Message[] {
    const path = `${PREFIX}/lease?max=${toU32(max, "max")}&visibility_ms=${toU64(visibilityMs)}`;
    const messages = decodeMessages(this.call("POST", path, [], new Uint8Array()));
    if (messages === undefined || messages.length > max || messages.some((m) => !m.id || !m.attempt)) throw badMutation();
    return messages;
  }

  /** Deletes a leased message. `false` if this lease is no longer current
   * (it expired or was already settled). */
  ack(message: Pick<Message, "id" | "attempt">): boolean {
    return this.settle([{ id: message.id, attempt: message.attempt, outcome: "ack" }])[0] === true;
  }

  /** Makes a leased message visible again after `delayMs` (`undefined`: the
   * queue's backoff). `false` if this lease is no longer current. */
  retry(message: Pick<Message, "id" | "attempt">, delayMs?: number): boolean {
    const outcome: Outcome = delayMs === undefined ? "retry" : { retryAfterMs: delayMs };
    return this.settle([{ id: message.id, attempt: message.attempt, outcome }])[0] === true;
  }

  /** Settles several leased messages in one call; one flag per item, `true`
   * where the lease was current. */
  settle(items: Settlement[]): boolean[] {
    const flags = decodeCounts(this.call("POST", `${PREFIX}/settle`, [], encodeSettlements(items)));
    if (flags === undefined || flags.length !== items.length || flags.some((f) => f > 1n)) throw badMutation();
    return flags.map((f) => f === 1n);
  }

  /** How many messages are ready, delayed, in flight and dead. */
  stats(): Stats {
    const counts = decodeCounts(this.call("GET", `${PREFIX}/stats`, [], new Uint8Array()));
    if (counts === undefined || counts.length !== 4) throw badReply();
    const [ready, delayed, inFlight, dead] = counts.map(Number);
    return { ready, delayed, inFlight, dead };
  }

  /** The oldest `limit` dead-lettered messages. */
  deadLetters(limit: number): DeadLetter[] {
    const reply = this.call("GET", `${PREFIX}/dead?limit=${toU32(limit, "limit")}`, [], new Uint8Array());
    const items = decodeDead(reply);
    if (items === undefined) throw badReply();
    return items;
  }

  /** The dead letters after the one of (`failedAt`, `id`), oldest first: at
   * most `limit` (1 or more), and fewer when their bodies fill a call. From
   * `0, 0` they are all there; an empty page is the end. One that comes
   * meanwhile can be before the place: to follow new ones, start again from
   * `0, 0`. A queue whose class is built with an SDK before 0.27 refuses this. */
  deadLettersAfter(failedAt: number, id: number, limit: number): DeadLetter[] {
    // A page of none would look like the end.
    if (limit === 0) throw new RangeError("limit must be at least 1");
    const place = `failed_at=${toU64(failedAt)}&id=${toU64(id)}`;
    const reply = this.call("GET", `${PREFIX}/dead/page?${place}&limit=${toU32(limit, "limit")}`, [], new Uint8Array(), true);
    const items = decodeDead(reply, true);
    if (items === undefined) throw badReply();
    return items;
  }

  /** Deletes dead letters (at most `MAX_BATCH`) in one durable write; one flag
   * per id, `true` where it was there. A queue whose class is built with an
   * SDK before 0.27 refuses this. */
  deleteDeadLetters(ids: number[]): boolean[] {
    const reply = this.call("POST", `${PREFIX}/dead/delete`, [], encodeCounts(ids.map(toU64)), true);
    const flags = decodeCounts(reply);
    if (flags === undefined || flags.length !== ids.length || flags.some(f => f > 1n)) throw badMutation();
    return flags.map(f => f === 1n);
  }
}

/** Whether `req` is a push delivery from a queue (answer it with
 * `handleDelivery`). */
export function isDelivery(req: ActorRequest): boolean {
  return req.method === "POST" && req.path === DELIVER_PATH;
}

/** Answers a push delivery: `handle` gets the sending queue's address
 * (`tenant/class/name`) and each message, and returns its outcome. Return
 * the result from `fetch`. Deliveries from outside clients (without
 * `x-wasmkeep-caller`) get `403`. If `handle` throws, the exception
 * propagates (`fetch` then answers 500) and the queue retries the whole
 * batch with its backoff. Record handled ids in this actor's database, in
 * the same event, when a duplicate delivery would matter. */
export function handleDelivery(
  req: ActorRequest,
  handle: (queue: string, message: Message) => Outcome,
): ActorResponse {
  const queue = header(req.headers, "x-wasmkeep-caller");
  if (!queue) {
    return { status: 403, headers: { "content-type": "text/plain" }, body: "deliveries come from queue actors\n" };
  }
  const messages = decodeMessages(req.bytes());
  if (messages === undefined) {
    return { status: 400, headers: { "content-type": "text/plain" }, body: "malformed delivery\n" };
  }
  const outcomes: Settlement[] = messages.map((m) => ({ id: m.id, attempt: m.attempt, outcome: handle(queue, m) }));
  return {
    status: 200,
    headers: { "content-type": "application/octet-stream" },
    body: encodeSettlements(outcomes),
  };
}
