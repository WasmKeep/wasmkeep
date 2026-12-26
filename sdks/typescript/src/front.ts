/**
 * Writing a front (ADR 0023): the app's stateless `wasi:http` component,
 * which receives every request outside `/actor/` and `/_wasmkeep/`, holds
 * no state, and calls the app's actors as an inside caller.
 *
 * ```ts
 * import { actors, defineFront, unavailable } from "@wasmkeep/sdk/front";
 *
 * export default defineFront({
 *   fetch(req) {
 *     try {
 *       return actors.call("todos/alice", { path: "/" }).text();
 *     } catch (e) {
 *       return unavailable(e);
 *     }
 *   },
 * });
 * ```
 *
 * Build with `wasmkeep-ts build src/front.ts --world front -o front.wasm`.
 * Import from `@wasmkeep/sdk/front` only: `@wasmkeep/sdk` brings the actor
 * world (storage, alarms, WebSockets), which a front does not have.
 */

/// <reference path="./globals.d.ts" />
/// <reference path="../types/actor.d.ts" />
// First: installs TextEncoder/TextDecoder on engines without them (QuickJS).
import "./text";
import "./console";
import { wake } from "./random";
import type { ResponseOutparam, IncomingRequest } from "wasi:http/types@0.2.12";
import { explainMissing } from "./engines";
import { describeError } from "./errors";
import { release, respond, toRequest } from "./handler";
import type { ActorRequest, ActorResponse } from "./request";

export { actors, env, CallError, type ActorAddress, type CallRequest, type CallResponse } from "./actors";
export {
  caller,
  handOff,
  host,
  isChannel,
  isChannelHandshake,
  acceptChannels,
  isWebSocket,
  json,
  parseCaller,
  scheme,
  unavailable,
  type ActorRequest,
  type ActorResponse,
  type Caller,
} from "./request";
/** Synchronous outbound HTTP (`http.fetch(url, {...})`); see ./http.ts. */
export * as http from "./http";
/** Typed operation contracts, codecs, the structured error envelope and
 * the typed client (`actorClient()`); see ./pure.ts and docs/typed-clients.md. */
export * from "./pure";
export { actorClient, actorTransport } from "./transport";


/** A front: its request handler. */
export interface FrontDefinition {
  /** Handles an HTTP request. */
  fetch(req: ActorRequest): ActorResponse;
}

/** Declares a front; `export default` it from the entry module. */
export function defineFront(definition: FrontDefinition): FrontDefinition {
  return definition;
}

/** The component's export for `definition`. Called by the build's
 * generated entry module (`--world front`); not needed in front code. */
export function frontExportsFor(definition: FrontDefinition) {
  return {
    incomingHandler: {
      handle(request: IncomingRequest, out: ResponseOutparam): void {
        wake();
        let response: ActorResponse;
        try {
          response = definition.fetch(toRequest(request));
        } catch (e) {
          console.error(explainMissing(describeError(e)));
          // The node's own words, as for a front in Rust, which stops at a panic.
          response = { status: 500, body: "internal server error\n" };
        }
        respond(out, response);
        release(request);
      },
    },
  };
}

/** The client of a key-value store, over a fixed number of shards or a map
 * (`new kv.Client("kv", 8)`); see ./kv-client.ts. Its cache lasts one request. */
export * as kv from "./kv-client";
/** The client of a queue (`new queue.Client("queue/jobs")`); see ./queue.ts. A queue
 * delivers to an actor, which `handleDelivery` is for; a front cannot be called. */
export * as queue from "./queue-client";
/** The client of workflows (`new workflow.Client("orders")`); see ./workflow-client.ts. */
export * as workflow from "./workflow-client";
/** The client of a database that one actor keeps (`new db.Client("db/main")`); see
 * ./db-client.ts. */
export * as db from "./db-front";
/** The client of a map's directory (`new directory.Client("directory/m")`); see
 * ./directory-client.ts. */
export * as directory from "./directory-front";
/** An operator's calls to a sharded map (`new shard.Admin("kv", "users")`); see
 * ./shard-client.ts. */
export * as shard from "./shard-front";
/** HTTP publish and history helpers for internal rooms. */
export * as broadcast from "./broadcast-client";
export * as room from "./room";
/** Aggregation-tree client (`new aggregate.Client("views", { route: { leaves: 8 } })`); see ./aggregate.ts. */
export * as aggregate from "./aggregate-client";

/** A readable description of a thrown value: an `Error`'s name and
 * message, and a WIT error's payload instead of `[object Object]`. */
export { describeError } from "./errors";
