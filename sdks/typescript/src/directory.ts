/** Reaches a directory map (ADR 0040): `new directory.Client("directory/bg:lobby")`. The
 * class is `directory.wasm` of a release; only the map's creator may change it. */
import { goneAll } from "./gone";
export { Client } from "./directory-client";
export { point, DirectoryError, MAX_ENTRIES, MAX_META, type Map, type Entry, type Change, type Keep } from "./directory-state";
/** Went in 0.22: deploy the release's `directory.wasm` as this class. */
export const [define, init, handle] = goneAll("The class of a directory in TypeScript (`directory.define`, `init`, `handle`)", "0.22", "deploy the release's `directory.wasm` as this class");
