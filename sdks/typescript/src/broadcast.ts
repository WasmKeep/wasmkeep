/** A big room (ADR 0040): `Client`, for a front and the app's actors. Its classes are the
 * release's `big-room.wasm`, as `room`, `pusher`, `edge` and `relay`. */
import { goneAll } from "./gone";
export { Client, type Disconnected } from "./broadcast-client";
export type { Epoch, History, Message, Position, Publish } from "./room-types";
/** Went in 0.22: deploy the release's `big-room.wasm` as `room`, `pusher`, `edge` and
 * `relay`, all in one deploy. The options are its configuration. */
export const [define, definePusher, defineEdge, defineRelay, Core, serve, errorMessage, Round, local, Pulled] = goneAll(
    "The classes of a big room in TypeScript (`broadcast.define`, `definePusher`, `defineEdge`, `defineRelay`)", "0.22",
    "deploy the release's `big-room.wasm` as `room`, `pusher`, `edge` and `relay`, with the options as its configuration");
