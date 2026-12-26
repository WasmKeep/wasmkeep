// The test kit's client against a program that speaks as `wasmkeep test-kit` does, and, where
// WASMKEEP_BIN names the real one, against examples/orders.

import { test } from "node:test";
import assert from "node:assert/strict";
import { chmodSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { TestApp, everyDeath } from "../src/test-kit.mjs";

const real = process.env.WASMKEEP_BIN;

/** A kit that gives these answers, in order, and keeps what it was asked. */
function fake(first: unknown, answers: unknown[]): () => string[] {
  const dir = mkdtempSync(join(tmpdir(), "wk-kit-"));
  const [program, log] = [join(dir, "kit.mjs"), join(dir, "log")];
  writeFileSync(log, "");
  writeFileSync(
    program,
    `#!${process.execPath}
import { appendFileSync } from "node:fs";
import { createInterface } from "node:readline";
const answers = ${JSON.stringify(answers)};
console.log(${JSON.stringify(JSON.stringify(first))});
for await (const line of createInterface({ input: process.stdin })) {
  appendFileSync(${JSON.stringify(log)}, line + "\\n");
  console.log(JSON.stringify(answers.shift() ?? { ok: { deaths: [], stalls: 0 } }));
}
`,
  );
  chmodSync(program, 0o755);
  process.env.WASMKEEP_BIN = program;
  return () => readFileSync(log, "utf8").trimEnd().split("\n");
}

const ready = { ready: { url: "http://127.0.0.1:1", form: 1 } };

test("what is asked of the kit, and what it answers", async () => {
  const asked = fake(ready, [{ ok: {} }, { ok: {} }, { ok: {} }, { ok: { deaths: [1, 2] } }, { error: "no class x" }]);
  {
    await using app = await TestApp.start("p");
    assert.equal(app.url, "http://127.0.0.1:1");
    await app.nodeDies({ before: "save", actor: "orders/main" });
    await app.nodeDies({ after: "save", actor: "orders/main" });
    await app.nodeDiesNow();
    assert.equal(await app.deaths(), 2);
    await assert.rejects(app.nodeDies({ after: "save", actor: "x/y" }), /no class x/);
    await assert.rejects(app.nodeDies({ actor: "x/y" } as never), TypeError);
  }
  assert.deepEqual(asked().slice(0, 4), [
    '{"do":"die","at":"before-save","actor":"orders/main"}',
    '{"do":"die","at":"after-save","actor":"orders/main"}',
    '{"do":"die","at":"now"}',
    '{"do":"status"}',
  ]);
});

test("a death that does not come fails the test, and values are given", async () => {
  const armed = { ok: { armed: { actor: "orders/other" }, deaths: [], stalls: 0 } };
  fake(ready, [{ ok: {} }, armed]);
  const unused = async () => {
    await using app = await TestApp.start("p", { values: { A: "x=y" }, serve: ["--no-alarms"] });
    await app.nodeDies({ after: "save", actor: "orders/other" });
  };
  await assert.rejects(unused(), /was to die at a write of orders\/other/);
  // Asked until it is answered: nobody listens at first.
  const answers = [new TypeError("fetch failed", { cause: "refused" }), new Response("tea")];
  const plain = globalThis.fetch;
  globalThis.fetch = (async () => {
    const next = answers.shift();
    if (next instanceof Response) return next;
    throw next;
  }) as typeof fetch;
  try {
    fake(ready, []);
    await using app = await TestApp.start("p");
    assert.equal(await (await app.fetchUntilAnswered("/orders")).text(), "tea");
  } finally {
    globalThis.fetch = plain;
  }
});

test("a kit of another form, and none", async () => {
  fake({ ready: { url: "", form: 2 } }, []);
  await assert.rejects(TestApp.start("p"), /use the same version/);
  process.env.WASMKEEP_BIN = "/nowhere/wasmkeep";
  await assert.rejects(TestApp.start("p"), /needs the wasmkeep command/);
});

test("each death is a run; a stall is not the app's fault", async () => {
  const one = (more: object) => ({ ok: { case: { number: 1, ...more } } });
  let runs = 0;
  let asked = fake(ready, [one({}), one({}), one({}), { ok: { case: null, deaths: 2 } }]);
  await everyDeath("p", async () => void runs++);
  assert.equal(runs, 3);
  assert.deepEqual(asked()[0], '{"do":"case","failed":false}');

  // It fails, once because the machine stalled, and then by itself.
  runs = 0;
  asked = fake(ready, [one({}), one({ again: true }), { ok: { failed: "the node died before save 1 of 1" } }]);
  const wrong = everyDeath("p", async () => assert.fail(`run ${++runs}`));
  await assert.rejects(wrong, /run 2/);
  assert.equal(asked()[1], '{"do":"case","failed":true}');

  fake(ready, [one({}), { ok: { says: "this machine stood still, or was too busy" } }]);
  await assert.rejects(everyDeath("p", async () => assert.fail("the app")), /^Error: this machine stood still/);
  // A test that passes, and saves otherwise each time.
  fake(ready, [one({}), { ok: { says: "this test does not save the same" } }]);
  await assert.rejects(everyDeath("p", async () => {}), /does not save the same/);
  fake(ready, [one({}), { ok: { case: null, deaths: 0 } }]);
  await assert.rejects(everyDeath("p", async () => {}), /saved nothing/);
});

// ---- what every SDK's kit is asked, with one list of what comes of it (sdks/test-kit-story.txt)

const orders = "/actor/orders/main";
// The bundle runs in a directory of its own; npm test, in the package's.
const project = join(process.cwd(), "../../examples/orders");
const story = readFileSync(join(process.cwd(), "../test-kit-story.txt"), "utf8");
const onARealNode = { skip: !real && "WASMKEEP_BIN names no wasmkeep" };

/** What came, line by line; the same again is noted once. */
class Told {
  #lines: string[] = [];
  note(line: string) {
    if (this.#lines.at(-1) !== line) this.#lines.push(line);
  }
  is(name: string) {
    const part = story.split(`\n[${name}]\n`)[1].split("\n\n")[0].trimEnd();
    assert.equal(this.#lines.join("\n"), part, name);
    this.#lines = [];
  }
}

const post = (body: string, key?: string) => ({ method: "POST", body, headers: key ? { "idempotency-key": key } : undefined });
const list = async (app: TestApp) => (await (await app.fetchUntilAnswered(orders)).text()).trimEnd().replaceAll("\n", ",");
const answered = (sent: Promise<unknown>) => sent.then(() => "an answer", () => "no answer");
/** What a promise says as it fails. */
const failure = async (failing: Promise<unknown>) => {
  return failing.then(() => "nothing: it passed", (e: Error) => e.message);
};

test("without the command", async () => {
  process.env.WASMKEEP_BIN = "/nowhere/wasmkeep";
  const told = new Told();
  told.note(`fails: ${(await failure(TestApp.start(project))).split(" (here")[0]}`);
  told.is("without the command");
});

test("an order sent again", onARealNode, async () => {
  process.env.WASMKEEP_BIN = real;
  const told = new Told();
  await using app = await TestApp.start(project);
  await app.nodeDies({ after: "save", actor: "orders/main" });
  told.note(`after-save: ${await answered(app.fetch(orders, post("tea", "k1")))}`);
  told.note(`orders: ${await list(app)}`);
  told.note(`sent again: ${(await app.fetch(orders, post("tea", "k1"))).status}`);
  told.note(`orders: ${await list(app)}`);
  await app.nodeDies({ before: "save", actor: "orders/main" });
  told.note(`before-save: ${await answered(app.fetch(orders, post("milk")))}`);
  told.note(`orders: ${await list(app)}`);
  await app.nodeDiesNow();
  told.note(`deaths: ${await app.deaths()}`);
  told.is("an order sent again");
});

test("a death that does not come", onARealNode, async () => {
  process.env.WASMKEEP_BIN = real;
  const told = new Told();
  const unused = async () => {
    await using app = await TestApp.start(project, { values: { A: "x=y" }, serve: ["--no-alarms"] });
    const refused = await failure(app.nodeDies({ after: "save", actor: "x/y" }));
    told.note(`refused: ${refused.split(" in ")[0]}`);
    await app.nodeDies({ after: "save", actor: "orders/other" });
    told.note(`sent: ${(await app.fetchUntilAnswered(orders, post("tea"))).status}`);
  };
  told.note(`fails: ${await failure(unused())}`);
  told.is("a death that does not come");
});

test("every death, with a key and without", onARealNode, async () => {
  process.env.WASMKEEP_BIN = real;
  const told = new Told();
  const oneOrder = (key?: string) => {
    let died = 0;
    return async (app: TestApp) => {
      await app.fetchUntilAnswered(orders, post("tea", key));
      const [all, now] = [await list(app), await app.deaths()];
      told.note(`${now > died ? "a" : "no"} death: ${all}`);
      died = now;
      assert.equal(all, "tea");
    };
  };
  await everyDeath(project, oneOrder("k1"));
  told.note("passes");
  told.is("every death, with a key");

  const plain = console.error;
  let where = "";
  console.error = (line: string) => void (where = line.replace(/^test kit: /, ""));
  try {
    await assert.rejects(everyDeath(project, oneOrder()), /tea,tea/);
  } finally {
    console.error = plain;
  }
  told.note("fails");
  told.is("every death, without a key");
  told.note(where);
  told.is("where it was");
});

test("every death of a test that proves nothing", onARealNode, async () => {
  process.env.WASMKEEP_BIN = real;
  const told = new Told();
  told.note(`fails: ${await failure(everyDeath(project, async () => {}))}`);
  told.is("every death, nothing saved");
  let runs = 0;
  const more = everyDeath(project, async (app) => {
    runs++;
    for (let i = 0; i < runs; i++) await app.fetchUntilAnswered(orders, post("tea"));
  });
  told.note(`fails: ${await failure(more)}`);
  told.is("every death, otherwise each time");
});

// ---- where a real node cannot be brought to it

const fakeKit = join(process.cwd(), "../test-kit-fake.py");

test("an answer that does not come whole", async () => {
  process.env.WASMKEEP_BIN = fakeKit;
  const told = new Told();
  await using app = await TestApp.start("plain", { values: { A: "x=y" } });
  for (const path of ["refused", "cut"]) {
    const once = await app.fetch(`/${path}`).then((r) => r.text(), () => "no answer");
    told.note(`${path}, once: ${once}`);
    told.note(`${path}, until answered: ${(await (await app.fetchUntilAnswered(`/${path}`)).text()).trimEnd()}`);
  }
  const echo = await app.fetch("/echo", { method: "POST", body: new Uint8Array([0, 0xff, 0x41]) });
  told.note(`echo: ${[...new Uint8Array(await echo.arrayBuffer())].map((b) => b.toString(16).padStart(2, "0")).join("")}`);
  told.note(`deaths: ${await app.deaths()}`);
  told.is("an answer that does not come whole (plain)");
});

test("a test that would pass", async () => {
  process.env.WASMKEEP_BIN = fakeKit;
  const told = new Told();
  const scope = async (project: string, death: boolean) => {
    await using app = await TestApp.start(project);
    if (death) await app.nodeDies({ after: "save", actor: "orders/main" });
  };
  told.note(`fails: ${await failure(scope("plain", true))}`);
  told.is("a forgotten last step (plain)");
  const closed = async () => {
    const app = await TestApp.start("plain");
    await app.nodeDies({ after: "save", actor: "orders/main" });
    await app.close();
  };
  told.note(`fails: ${await failure(closed())}`);
  told.is("a forgotten last step (plain)");
  told.note(`fails: ${await failure(scope("gone", false))}`);
  told.is("a kit that cannot be asked (gone)");
  told.note(`fails: ${await failure(everyDeath("no-count", async () => {}))}`);
  told.is("every death, without a count (no-count)");
  told.note(`fails: ${await failure(everyDeath("plain", async () => assert.fail("the test")))}`);
  told.is("every death, no word on a failure (plain)");
});
