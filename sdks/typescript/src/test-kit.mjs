// Tests of an app whose node dies at a write: `@wasmkeep/sdk/test-kit`. For Node, with any
// test runner; not for a component. What it does is in `wasmkeep test-kit`, which it starts
// and speaks to in lines of JSON; Rust's is crates/wasmkeep-sdk/src/test_kit.rs.
//
// JavaScript and not TypeScript: Node strips no types under node_modules.

import { spawn } from "node:child_process";
import { createInterface } from "node:readline";

/** The form of the lines that `wasmkeep test-kit` speaks. */
const FORM = 1;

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
      throw new Error("this SDK and the wasmkeep command do not fit each other: use the same version");
    }
    return new TestApp(kit, ready.url);
  }

  fetch(path, init) {
    return fetch(new URL(path, this.url), init);
  }

  async fetchUntilAnswered(path, init) {
    const started = Date.now();
    for (;;) {
      try {
        return await this.fetch(path, init);
      } catch (e) {
        // What is wrong with the request itself is so each time.
        if (Date.now() - started > 60_000 || e?.cause === undefined) throw e;
      }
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

  async stalls() {
    return (await this.#kit.ask({ do: "status" })).stalls;
  }

  async close() {
    await this.#kit.close();
  }

  async [Symbol.asyncDispose]() {
    const { armed, stalls } = await this.#kit.ask({ do: "status" }).catch(() => ({}));
    if (stalls > 0) {
      console.error(
        `note: this machine stalled ${stalls} times during this test, for longer than a node's lease. ` +
          "If it failed, that may be why: run it again",
      );
    }
    await this.close();
    if (armed) {
      throw new Error(`the node was to die at a write of ${armed.actor}, and that actor saved nothing since`);
    }
  }

  /** A step of everyDeath. */
  static case(app, failed) {
    return app.#kit.ask({ do: "case", failed });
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
      if (!failed) continue;
      if (said.stalled) throw new Error(said.stalled);
      if (said.failed) {
        console.error(`everyDeath: ${said.failed}`);
        throw failed.e;
      }
      console.error("everyDeath: this machine stalled: the same once more");
    }
    if (said.deaths === 0) {
      throw new Error("everyDeath: the app saved nothing in this test, so no node died");
    }
    if (said.missed > 0) {
      console.error(
        `everyDeath: ${said.missed} of ${said.deaths} deaths did not come: this test does not save the same number of times in each run`,
      );
    }
  } finally {
    await app.close();
  }
}
