/** Counting trees (ADR 0047): the client. Deploy the release's `tree.wasm` as the app's
 * internal `leaf` class and again as its internal `sum` class, both batched, beside
 * `directory.wasm`.
 *
 * Reads are eventual. Plain adds can be lost with unreplicated writes. Retrying an add can
 * count it twice; the client itself tries the next leaf once only when the first never ran
 * the add (its queue or its series were full). */
import { goneAll } from "./gone";
export { Client, type Route, type ClientOptions, type Page } from "./aggregate-client";
export { AggregateError, makeConfig, type Config, type ConfigOptions, type Total, type Stats, type ErrorKind } from "./aggregate-state";
/** Went in 0.22: deploy the release's `tree.wasm` as both classes. `flushEveryMs` is
 * `FLUSH_EVERY_MS` in their configuration. */
export const [define, init, handle, alarm] = goneAll(
    "The node of a counting tree in TypeScript (`aggregate.define`, `init`, `handle`, `alarm`)", "0.22",
    "deploy the release's `tree.wasm` as both classes, with `flushEveryMs` as `FLUSH_EVERY_MS` in their configuration");
