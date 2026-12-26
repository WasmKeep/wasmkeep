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
  await assert.rejects(everyDeath("p", async () => assert.fail("the app")), /^Error: everyDeath: this machine stood still/);
  // A test that passes, and saves otherwise each time.
  fake(ready, [one({}), { ok: { says: "this test does not save the same" } }]);
  await assert.rejects(everyDeath("p", async () => {}), /does not save the same/);
  fake(ready, [one({}), { ok: { case: null, deaths: 0 } }]);
  await assert.rejects(everyDeath("p", async () => {}), /saved nothing/);
});

const orders = "/actor/orders/main";
// The bundle runs in a directory of its own; npm test, in the package's.
const project = join(process.cwd(), "../../examples/orders");

test("an order is kept once wherever the node dies", { skip: !real && "WASMKEEP_BIN names no wasmkeep" }, async () => {
  process.env.WASMKEEP_BIN = real;
  const headers = { "idempotency-key": "k1" };
  const order = (app: TestApp, init: RequestInit = { headers }) => app.fetch(orders, { method: "POST", body: "tea", ...init });
  const list = async (app: TestApp) => (await app.fetch(orders)).text();
  {
    await using app = await TestApp.start(project);
    await app.nodeDies({ after: "save", actor: "orders/main" });
    await assert.rejects(order(app));
    assert.equal(await list(app), "tea\n");
    assert.equal((await order(app)).status, 200);
    assert.equal(await list(app), "tea\n");
    assert.equal(await app.deaths(), 1);
  }
  const until = async (app: TestApp, init: RequestInit = { headers }) => {
    await app.fetchUntilAnswered(orders, { method: "POST", body: "tea", ...init });
    assert.equal(await list(app), "tea\n");
  };
  await everyDeath(project, (app) => until(app));
  // Without its key, one of the deaths leaves two.
  await assert.rejects(everyDeath(project, (app) => until(app, {})), /tea\\ntea\\n/);
});
