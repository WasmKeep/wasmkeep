/**
 * The WasmKeep TypeScript SDK: write actors as plain TypeScript.
 *
 * ```ts
 * import { defineActor, storage } from "@wasmkeep/sdk";
 *
 * export default defineActor({
 *   init() {
 *     storage.exec("CREATE TABLE IF NOT EXISTS counter (n INTEGER NOT NULL)");
 *   },
 *   fetch(req) {
 *     return `hello from ${req.path}\n`;
 *   },
 * });
 * ```
 *
 * Build with `wasmkeep-ts build src/index.ts -o actor.wasm`, then serve with
 * `wasmkeep serve --actor NAME=actor.wasm`. Every handler runs one event at a
 * time per actor: no locks needed.
 */

/// <reference path="./globals.d.ts" />
// The host interfaces imported below (`wasmkeep:actor/*`, `wasi:*`): this
// reference is how a project that installed the package finds their types.
/// <reference path="../types/actor.d.ts" />
// First: installs TextEncoder/TextDecoder on engines without them (QuickJS).
import "./text";
import "./console";
import { wake } from "./random";
import { explainMissing } from "./engines";
import { describeError } from "./errors";
import * as wkAlarms from "wasmkeep:actor/alarms@0.2.0";
import * as wkSockets from "wasmkeep:actor/websockets@0.2.0";
import { own } from "./bytes";
import type { IncomingRequest, ResponseOutparam } from "wasi:http/types@0.2.12";
import { release, respond, toRequest } from "./handler";
import type { ActorRequest, ActorResponse } from "./request";

/** The client of a database kept by one actor (`new db.Client("db/main", { migrations })`);
 * see ./db.ts. */
export * as db from "./db";
export * as shard from "./shard";
export * as directory from "./directory";
export * as aggregate from "./aggregate";
export * as broadcast from "./broadcast";
export * as room from "./room";
/** Key-value storage over shard actors (`new kv.Client("kv", 8)`); see ./kv.ts. */
export * as kv from "./kv";
/** Queues over queue actors (`new queue.Client("queue/jobs")`,
 * `queue.handleDelivery`); see ./queue.ts. */
export * as queue from "./queue";
/** Durable workflows on actors (`workflow.define(...)`,
 * `new workflow.Client("orders")`); see ./workflow.ts. */
export * as workflow from "./workflow";
/** Synchronous outbound HTTP (`http.fetch(url, {...})`); see ./http.ts. */
export * as http from "./http";

// ---------------------------------------------------------------- storage

export { storage, SqlError, type Row, type SqlValue } from "./storage";

// ----------------------------------------------------------------- alarms

/** The actor's single alarm. It fires `alarm()` at least once, also after a
 * crash or a move to another node. */
export const alarms = {
  /** Sets (replaces) the alarm: a time in ms since the Unix epoch, or a Date. */
  set(at: number | Date): void {
    wkAlarms.setAlarm(BigInt(at instanceof Date ? at.getTime() : Math.floor(at)));
  },
  /** The pending alarm (ms since the Unix epoch), if any. */
  get(): number | undefined {
    // An unset alarm (WIT `none`) is `undefined` on StarlingMonkey, `null` on QuickJS.
    const at: bigint | null | undefined = wkAlarms.getAlarm();
    return at == null ? undefined : Number(at);
  },
  /** Cancels the alarm. */
  clear(): void {
    wkAlarms.clearAlarm();
  },
};

// ----------------------------------------------------------- actor calls

export { actors, env, CallError, type ActorAddress, type CallRequest, type CallResponse } from "./actors";
/** Who sent a request, its host and scheme, and the answer to a failed
 * call (ADR 0023); see ./request.ts. */
export {
  caller,
  host,
  json,
  HeaderList,
  parseCaller,
  scheme,
  unavailable,
  type ActorRequest,
  type ActorResponse,
  type Caller,
  type HeadersInit,
} from "./request";

/** Typed operation contracts, codecs, the structured error envelope and
 * the typed client (`actorClient()`); see ./pure.ts and docs/build/typed-clients.md. */
export * from "./pure";
export { actorClient, actorTransport } from "./transport";

// ------------------------------------------------------------- websockets

/** A WebSocket connection id. */
export type ConnId = bigint;

import { trySend } from "./sockets";
import { hostText } from "./text";
export const sockets = {
  trySend,
  /** Sends a text or binary message. Returns false if the connection is
   * gone or its buffer is full. */
  send(conn: ConnId, data: string | Uint8Array): boolean {
    try {
      wkSockets.send(conn, typeof data === "string" ? { tag: "text", val: hostText(data) } : { tag: "binary", val: data });
      return true;
    } catch {
      return false;
    }
  },
  /** Sends to every open connection of this actor, except `except`. */
  broadcast(data: string | Uint8Array, except?: ConnId): void {
    for (const conn of wkSockets.connections()) {
      if (conn !== except) sockets.send(conn, data);
    }
  },
  /** Closes a connection. */
  close(conn: ConnId, code = 1000, reason = ""): void {
    wkSockets.close(conn, code, reason);
  },
  /** This actor's open connections. */
  connections(): ConnId[] {
    return Array.from(wkSockets.connections());
  },
};

// ------------------------------------------------------------------- HTTP

/** An actor: every hook is optional. */
export interface ActorDefinition {
  /** Runs once per component version, before any other event (migrations). */
  init?(): void;
  /** Handles an HTTP request. */
  fetch?(req: ActorRequest): ActorResponse;
  /** The alarm fired. Throwing retries it with backoff. */
  alarm?(): void;
  websocket?: {
    /** A client connected. Return false (or throw) to refuse it. Without
     * it, connections are accepted when there is a `message` hook, and
     * refused otherwise. */
    open?(conn: ConnId, path: string): boolean | void;
    message?(conn: ConnId, data: string | Uint8Array): void;
    close?(conn: ConnId, code: number, reason: string): void;
  };
}

/** Declares an actor; `export default` it from the entry module. */
export function defineActor(definition: ActorDefinition): ActorDefinition {
  return definition;
}

/** The component exports for `definition`. Called by the build's generated
 * entry module; not needed in actor code. */
export function exportsFor(definition: ActorDefinition) {
  const failed = (e: unknown) => explainMissing(describeError(e));
  return {
    // A thrown string is the WIT `result` error (shown in the host's logs).
    onInit(): void {
      wake();
      try {
        definition.init?.();
      } catch (e) {
        throw failed(e);
      }
    },
    onAlarm(): void {
      wake();
      try {
        definition.alarm?.();
      } catch (e) {
        throw failed(e);
      }
    },
    onWebsocketOpen(conn: bigint, path: string): void {
      wake();
      const { open, message } = definition.websocket ?? {};
      if (!open && !message) throw "this actor takes no WebSockets";
      let accepted: boolean | void = true;
      try {
        if (open) accepted = definition.websocket!.open!(conn, path);
      } catch (e) {
        throw failed(e);
      }
      if (accepted === false) throw "refused";
    },
    onWebsocketMessage(conn: bigint, msg: { tag: "text"; val: string } | { tag: "binary"; val: Uint8Array }): void {
      wake();
      try {
        definition.websocket?.message?.(conn, msg.tag === "text" ? msg.val : own(msg.val));
      } catch (e) {
        throw Error(failed(e));
      }
    },
    onWebsocketClose(conn: bigint, code: number, reason: string): void {
      wake();
      try {
        definition.websocket?.close?.(conn, code, reason);
      } catch (e) {
        throw Error(failed(e));
      }
    },
    incomingHandler: {
      handle(request: IncomingRequest, out: ResponseOutparam): void {
        wake();
        const req = toRequest(request);
        let response: ActorResponse;
        try {
          response = definition.fetch ? definition.fetch(req) : { status: 404, body: "no fetch handler\n" };
        } catch (e) {
          // The details (a thrown value's fields, a host error's) go to the
          // log only: a 500 body says nothing a caller should not see.
          console.error(failed(e));
          response = { status: 500, body: "actor error\n" };
        }
        respond(out, response);
        release(request);
      },
    },
  };
}
