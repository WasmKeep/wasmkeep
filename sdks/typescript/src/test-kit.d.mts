/**
 * Tests of an app whose node dies, at the moment of a write that no request from outside
 * can choose. For Node, with any test runner; not for a component.
 *
 * ```ts
 * import { test } from "node:test";
 * import assert from "node:assert/strict";
 * import { TestApp, everyDeath } from "@wasmkeep/sdk/test-kit";
 *
 * test("an order sent again is kept once", async () => {
 *   await using app = await TestApp.start("wasmkeep.toml");
 *   const order = () =>
 *     app.fetch("/actor/orders/main", { method: "POST", headers: { "idempotency-key": "k1" }, body: "tea" });
 *   await app.nodeDies({ after: "save", actor: "orders/main" });
 *   await assert.rejects(order());
 *   assert.equal((await order()).status, 200);
 *   assert.equal(await (await app.fetch("/actor/orders/main")).text(), "tea\n");
 * });
 * ```
 *
 * It builds the project and runs it on a real node, with a bucket in memory, and needs the
 * `wasmkeep` command of this version: on `PATH`, or named by `WASMKEEP_BIN`. The app's
 * language does not matter.
 *
 * What it does not promise: docs/build/testing.md.
 */

/** At an actor's next durable write: `before`, nothing of it is left; `after`, it is kept, and nobody hears of it. */
export type Moment =
  | { before: "save"; after?: undefined; actor: string }
  | { after: "save"; before?: undefined; actor: string };

export interface StartOptions {
  /**
   * What the front and every class read with `env.get`: over `.env.local`, which reaches them
   * as with `wasmkeep dev`. What the project `requires` needs one.
   */
  values?: Record<string, string>;
  /** Flags of `wasmkeep serve` for the node, such as `["--allow-outbound", "127.0.0.1"]`. */
  serve?: string[];
}

/** An app of a `wasmkeep.toml` on a node of its own. */
export class TestApp implements AsyncDisposable {
  private constructor();
  /** Where the app answers, `http://127.0.0.1:PORT`: the same through every death. */
  readonly url: string;
  /**
   * Builds the project (a `wasmkeep.toml`, or its directory) and starts it.
   */
  static start(project: string, options?: StartOptions): Promise<TestApp>;
  /**
   * The app's answer to a request for this path. It rejects when the node dies: what was
   * asked for may have happened. One that comes while a node is dead waits for the next. It
   * rejects after a minute, too, and when the body is cut: the whole answer is read first. For
   * a stream, give the global `fetch` a path under `url`.
   */
  fetch(path: string, init?: RequestInit): Promise<Response>;
  /** The same until an answer comes, a minute at most: as a client does that may send it again. */
  fetchUntilAnswered(path: string, init?: RequestInit): Promise<Response>;
  /**
   * Kills the node at this moment, once. The next one starts by itself, with an empty disk. A
   * death that has not come when the app ends, by `await using` or `close`, fails the test: it
   * would have tested nothing.
   */
  nodeDies(moment: Moment): Promise<void>;
  /** Kills the node now, and resolves when the next one is there. */
  nodeDiesNow(): Promise<void>;
  /** How many nodes have died. */
  deaths(): Promise<number>;
  /** Ends the app, as `await using` does. It rejects if a death that was asked for has not come. */
  close(): Promise<void>;
  [Symbol.asyncDispose](): Promise<void>;
}

/**
 * Runs `test` twice without a death, and then once for each death that can come: before each
 * write that the app saved in the first run, and after it. Each run has the app as it was
 * deployed. Allow some 3 s for each: give your runner's test a longer time limit.
 *
 * Write the test as its clients behave: one that has no answer sends the same again. And have
 * it save the same each time: no random number of requests, no alarm that may come or not.
 *
 * It rejects as `test` does, after a line that says where the node died; and if the app does
 * not save the same in each run, or nothing. If the machine stood still, or was too busy,
 * meanwhile, the run is made again; the third time it says so, and nothing of the app.
 */
export function everyDeath(
  project: string,
  test: (app: TestApp) => Promise<void>,
  options?: StartOptions,
): Promise<void>;
