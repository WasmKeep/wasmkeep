// Tests of an app whose node dies at a write: `@wasmkeep/sdk/test-kit`. For Node, with any
// test runner; not for a component. What it does is in `wasmkeep test-kit`, which it starts
// and speaks to in lines of JSON; Rust's is crates/wasmkeep-sdk/src/test_kit.rs.
//
// JavaScript and not TypeScript: Node strips no types under node_modules.

import { spawn } from "node:child_process";
import { createInterface } from "node:readline";

/** The form of the lines that `wasmkeep test-kit` speaks. */
const FORM = 1;
const MISFIT = "this SDK and the wasmkeep command do not fit each other: use the same version";
/** How long a request may take, whatever comes of it, and how long the same is sent again. */
const MINUTE = 60_000;

/** The kit's process, asked one line at a time. */
class Kit {
  #process;
  #waiting = [];
  #ended;

  constructor(project, { values = {}, serve = [] }) {
    const program = process.env.WASMKEEP_BIN || "wasmkeep";
    const given = Object.entries(values).map(([name, value]) => `--value=${name}=${value}`);
    this.#process = spawn(program, ["test-kit", "--project", project, ...given, "--", ...serve], {
      stdio: ["pipe", "pipe", "inherit"],
    });
    const end = (why) => {
      this.#ended ??= why;
      for (const { fail } of this.#waiting.splice(0)) fail(this.#ended);
    };
    this.#process.on("error", (e) => {
      end(new Error(`the test kit needs the wasmkeep command, on PATH or named by WASMKEEP_BIN (here ${program}): ${e.message}`));
    });
    // One that ended says so where its answer is waited for.
    this.#process.stdin.on("error", () => {});
    const lines = createInterface({ input: this.#process.stdout });
    lines.on("line", (line) => {
      const next = this.#waiting.shift();
      if (this.#waiting.length === 0) this.#hold(false);
      next?.done(JSON.parse(line));
    });
    lines.on("close", () => end(new Error("the test kit ended: its log is above")));
  }

  /** Whether the kit keeps this process running: only while an answer is waited for. */
  #hold(on) {
    for (const what of [this.#process, this.#process.stdin, this.#process.stdout]) {
      if (on) what.ref?.();
      else what.unref?.();
    }
  }

  line() {
    if (this.#ended) return Promise.reject(this.#ended);
    this.#hold(true);
    return new Promise((done, fail) => this.#waiting.push({ done, fail }));
  }

  async ask(asked) {
    const line = this.line();
    this.#process.stdin.write(`${JSON.stringify(asked)}\n`);
    const said = await line;
    if (said.error !== undefined) throw new Error(said.error);
    return said.ok;
  }

  /** The end of its input ends the kit, and its node. */
  async close() {
    if (this.#process.exitCode !== null || this.#process.signalCode !== null) return;
    const gone = new Promise((done) => this.#process.once("close", done));
    this.#process.ref();
    this.#process.stdin.end();
    await gone;
  }
}

export class TestApp {
  #kit;
  #closed = false;
  /** Where the app answers, the same through every death. */
  url;

  constructor(kit, url) {
    this.#kit = kit;
    this.url = url;
  }

  static async start(project, options = {}) {
    const kit = new Kit(project, options);
    const { ready } = await kit.line();
    if (ready?.form !== FORM) {
      await kit.close();
      throw new Error(MISFIT);
    }
    return new TestApp(kit, ready.url);
  }

  async fetch(path, init = {}) {
    const limit = AbortSignal.timeout(MINUTE);
    const signal = init.signal ? AbortSignal.any([init.signal, limit]) : limit;
    const answer = await fetch(new URL(path, this.url), { ...init, signal });
    // A body that is cut is no answer.
    const body = await answer.arrayBuffer();
    return new Response([204, 205, 304].includes(answer.status) ? null : body, answer);
  }

  async fetchUntilAnswered(path, init) {
    const started = Date.now();
    for (;;) {
      try {
        return await this.fetch(path, init);
      } catch (e) {
        // What is wrong with the request itself is so each time.
        if (Date.now() - started > MINUTE || e?.cause === undefined) throw e;
      }
      await new Promise((done) => setTimeout(done, 10));
    }
  }

  async nodeDies({ before, after, actor }) {
    if ((before === "save") === (after === "save")) {
      throw new TypeError('nodeDies takes { before: "save", actor } or { after: "save", actor }');
    }
    await this.#kit.ask({ do: "die", at: before ? "before-save" : "after-save", actor });
  }

  async nodeDiesNow() {
    await this.#kit.ask({ do: "die", at: "now" });
  }

  async deaths() {
    return (await this.#kit.ask({ do: "status" })).deaths.length;
  }

  async close() {
    if (this.#closed) return;
    this.#closed = true;
    let armed;
    try {
      ({ armed } = await this.#kit.ask({ do: "status" }));
    } finally {
      await this.#kit.close();
    }
    if (armed) {
      throw new Error(`the node was to die at a write of ${armed.actor}, and that actor saved nothing since`);
    }
  }

  [Symbol.asyncDispose]() {
    return this.close();
  }

  /** A step of everyDeath. */
  static case(app, failed) {
    return app.#kit.ask({ do: "case", failed });
  }

  /** Its end: the last case can end without its death. */
  static end(app) {
    app.#closed = true;
    return app.#kit.close();
  }
}

export async function everyDeath(project, test, options) {
  const app = await TestApp.start(project, options);
  try {
    let said = await TestApp.case(app, false);
    while (said.case) {
      let failed;
      try {
        await test(app);
      } catch (e) {
        failed = { e };
      }
      said = await TestApp.case(app, failed !== undefined);
      if (said.says) throw new Error(said.says);
      if (failed && said.failed) {
        console.error(`test kit: ${said.failed}`);
        throw failed.e;
      }
      // It is made again, or the kit has no word for it.
      if (failed && !said.case) throw new Error(MISFIT);
    }
    if (typeof said.deaths !== "number") throw new Error(MISFIT);
    if (said.deaths === 0) throw new Error("the app saved nothing in this test, so no node died");
  } finally {
    await TestApp.end(app);
  }
}
