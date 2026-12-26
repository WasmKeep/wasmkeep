/** The client of a big room (ADR 0040), under the name every SDK has it by:
 * publish into the room, read its history, and hand a browser's socket to its
 * edge from a front. The room's classes are in `broadcast`. */
export { Client, historyJSON, join, pusherOf } from "./broadcast-client";
export { disconnect, serve, type Access, type ServeOptions } from "./room-serve";
export type { Epoch, History, Message, Position, Publish } from "./room-types";
