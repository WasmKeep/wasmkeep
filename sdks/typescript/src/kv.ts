/**
 * Key-value storage built from actors (ADR 0015): the client side.
 *
 * Keys are spread over a fixed number of shard actors of one class
 * (`<class>/shard-0` .. `shard-<n-1>`), chosen by FNV-1a 64 of the key
 * modulo `n`. Each shard keeps its keys in its own SQLite database, so every
 * operation on a key is strongly consistent. The shard class is the Rust
 * SDK's ready-made shard, deployed from `examples/jobs/kv`; this client
 * speaks its protocol (`/wasmkeep-kv/v1`) over `actors.call`.
 *
 * ```ts
 * import { kv } from "@wasmkeep/sdk";
 *
 * const store = new kv.Client("kv", 8);
 * const version = store.put("user:42", "Ada");
 * const entry = store.get("user:42");                  // { value, version, expiresAt? }
 * store.compareAndSet("user:42", version, "Ada L.");   // throws KvError "conflict" if it moved
 * ```
 *
 * @module
 */

import { gone, goneAll } from "./gone";
export * from "./kv-client";
const instead = "deploy the release's `sharded-kv.wasm` as this class";
/** Went in 0.22: deploy the release's `sharded-kv.wasm` as this class. */
export const defineMapped = gone("kv.defineMapped", "0.22", instead);
/** Went in 0.22, as `defineMapped`. */
export const [mapped, KvStore] = goneAll("The shards of a map in TypeScript (`kv.mapped`, `kv.KvStore`)", "0.22", instead);
