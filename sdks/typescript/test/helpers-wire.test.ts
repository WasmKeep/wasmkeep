// The bytes between the clients of the key-value store, the queue and
// workflows and the classes that answer them
// (conformance/patterns/helpers-0.25.0.txt): what this SDK sends, and what
// it reads, is what the SDKs before it do.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { install, type Request } from "./host-stub";
import * as kv from "../src/kv";
import * as queue from "../src/queue";
import * as workflow from "../src/workflow";
import { hex } from "../src/wire";
import type { ActorRequest } from "../src/index";

const file = process.env.HELPERS_WIRE ?? "../../conformance/patterns/helpers-0.25.0.txt";
const lines = readFileSync(file, "utf8").split("\n").filter(l => l !== "" && !l.startsWith("#")).map(l => l.split("|"));
const bytes = (h: string) => Uint8Array.from(h.match(/../g) ?? [], x => parseInt(x, 16));

const store = new kv.Client("kv", 1);
const q = new queue.Client("queue/jobs");
const flows = new workflow.Client("orders");
const message = (m: queue.Message) => `${m.id}/${m.attempt}@${m.enqueuedAt}:${hex(m.body)}`;
const status = (s: workflow.Status) =>
  `${s.state} ${s.positions}` +
  (s.wakeAt === undefined ? "" : ` until ${s.wakeAt}`) +
  (s.waitingFor.length === 0 ? "" : ` for ${s.waitingFor.join(",")}`) +
  (s.output === undefined ? "" : ` output ${hex(s.output)}`) +
  (s.error === undefined ? "" : ` error ${s.error}`);

/** Each case: the call, and what it gives as the file writes it. */
const CASES: Record<string, () => string> = {
  "kv.get": () => {
    const e = store.getFresh("user:42");
    return e ? `${hex(e.value)} v${e.version}${e.expiresAt === undefined ? "" : ` until ${e.expiresAt}`}` : "none";
  },
  "kv.put": () => String(store.put("user:42", "Ada")),
  "kv.put-if-absent": () => String(store.compareAndSet("user:42", undefined, "Ada")),
  "kv.put-at-6-local-ttl": () => String(store.putWith("user:42", "Ada", { expect: { version: 6 }, durable: false, ttlMs: 60_000 })),
  "kv.delete": () => String(store.delete("user:42")),
  "kv.list": () => store.list("us", "usa", 2).map(k => new TextDecoder().decode(k)).join(" "),
  "queue.send": () => q.sendBatch(["a", ""]).join(" "),
  "queue.send-later": () => String(q.sendDelayed("later", 3_600_000)),
  "queue.lease": () => q.lease(10, 30_000).map(message).join(" "),
  "queue.settle": () =>
    q.settle([
      { id: 1, attempt: 1, outcome: "ack" },
      { id: 2, attempt: 3, outcome: "retry" },
      { id: 3, attempt: 2, outcome: { retryAfterMs: 250 } },
    ]).map(Number).join(" "),
  "queue.stats": () => {
    const s = q.stats();
    return [s.ready, s.delayed, s.inFlight, s.dead].join(" ");
  },
  "queue.dead": () => q.deadLetters(100).map(d => `${message(d.message)} ${d.failedAt} ${d.reason}`).join(" "),
  "workflow.start": () => status(flows.start("o1", "{}")),
  "workflow.status": () => status(flows.status("o1")),
  "workflow.event": () => {
    flows.sendEvent("o1", "paid", "7");
    return "";
  },
  "workflow.cancel": () => status(flows.cancel("o1")),
};
/** The queue calls the consumer: the other way round. */
const DELIVER = "queue.deliver";

test("the clients send the bytes that every release has sent", () => {
  const sent = lines.filter(l => l[0] === "request" && l[1] !== DELIVER);
  assert.deepEqual(new Set(sent.map(l => l[1])), new Set(Object.keys(CASES)));
  for (const [, name, line, headers, body] of sent) {
    let seen: Request | undefined;
    install((_address, r) => {
      seen = { ...r, body: r.body.slice() };
      return { status: 503, headers: [], body: new Uint8Array() };
    });
    assert.throws(CASES[name]);
    assert.equal(`${seen!.method} ${seen!.path}`, line, name);
    // Their order says nothing.
    assert.deepEqual(seen!.headers.map(([k, v]) => `${k}=${v}`).sort(), headers.split(",").filter(h => h !== "").sort(), name);
    assert.equal(hex(seen!.body), body, name);
  }
});

test("the clients read the answers of every release", () => {
  let read = 0;
  for (const [, name, code, body, want] of lines.filter(l => l[0] === "answer" && l[1] !== DELIVER)) {
    install(() => ({ status: Number(code), headers: [], body: bytes(body) }));
    let got: string;
    try {
      got = CASES[name]();
    } catch (e) {
      got = (e as { kind: string }).kind;
    }
    assert.equal(got, want, name);
    read++;
  }
  assert(read > 15);
});

test("only a workflow's status may say more than a release knows", () => {
  for (const [, name, code, body] of lines.filter(l => l[0] === "answer" && l[1] !== DELIVER && l[2] === "200" && l[3] !== "")) {
    install(() => ({ status: Number(code), headers: [], body: bytes(body + "00") }));
    if (name.startsWith("workflow.")) CASES[name]();
    // The one number of a write is read without a look at the rest here; the SDK for C refuses it.
    else if (!/^kv\.(put|delete)/.test(name)) assert.throws(CASES[name], undefined, name);
  }
});

test("a consumer reads a delivery of every release, and answers it", () => {
  const [, , line, , body] = lines.find(l => l[0] === "request" && l[1] === DELIVER)!;
  const [, , , answer, outcomes] = lines.find(l => l[0] === "answer" && l[1] === DELIVER)!;
  const [method, path] = line.split(" ");
  const request: ActorRequest = {
    method,
    path,
    headers: { "x-wasmkeep-caller": "default/queue/jobs" },
    bytes: () => bytes(body),
    text: () => "",
    json: () => assert.fail(),
  };
  assert(queue.isDelivery(request));
  const seen: string[] = [];
  const said = outcomes.split(" ") as ("ack" | "retry")[];
  const r = queue.handleDelivery(request, (_from, m) => {
    seen.push(message(m));
    return said[seen.length - 1];
  }) as { status: number; body: Uint8Array };
  assert.deepEqual(seen, ["1/1@1000:61", "2/3@1001:"]);
  assert.equal(r.status, 200);
  assert.equal(hex(r.body), answer);
});

test("what 0.27 adds: a page of dead letters and their deletion", () => {
  if (!("deadLettersAfter" in q)) return; // This file runs on older releases too.
  const added = readFileSync("../../conformance/patterns/helpers-0.27.0.txt", "utf8").split("\n").filter(l => l.includes("|queue.")).map(l => l.split("|"));
  const said = (all: queue.DeadLetter[]) => all.map(d => `${message(d.message)}${d.bodyOmitted ? "omitted" : ""} ${d.failedAt} ${d.reason}`).join(" ");
  const calls: Record<string, () => string> = {
    "queue.dead": () => said(q.deadLetters(100)),
    "queue.dead-page": () => said(q.deadLettersAfter(9, 2, 100)),
    "queue.dead-delete": () => q.deleteDeadLetters([2, 9, 4]).map(Number).join(" "),
  };
  for (const [kind, name, ...v] of added) {
    let seen = "";
    install((_address, r) => {
      seen = `${r.method} ${r.path}|${r.headers.join()}|${hex(r.body)}`;
      return kind === "request" ? { status: 503, headers: [], body: new Uint8Array() } : { status: Number(v[0]), headers: [], body: bytes(v[1]) };
    });
    if (kind === "answer") assert.equal(calls[name](), v[2]);
    else assert.throws(calls[name], (e: unknown) => {
      if (kind === "error") assert.deepEqual([(e as queue.QueueError).kind, (e as Error).message], [v[2], v[3]]);
      if (kind === "other") assert((e as queue.QueueError).kind === "refused" && !(e as Error).message.includes("0.27"), v[1]);
      return e instanceof queue.QueueError;
    });
    if (kind === "request") assert.equal(seen, v.join("|"));
  }
  assert.equal(added.length, 35);
  // A page of none would look like the end: the queue is not asked.
  install(() => assert.fail("asked"));
  assert.throws(() => q.deadLettersAfter(0, 0, 0), /at least 1/);
});
