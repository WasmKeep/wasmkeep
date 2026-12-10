// The workflow runner over real SQLite, its clock set by each test: when a
// wait takes an event, what the status reports after sleeps, and which
// event names are accepted. The Rust runner's tests (workflow.rs) check the
// same rules.

import { test } from "node:test";
import assert from "node:assert/strict";
import * as sqlite from "./directory-storage-stub";
import { setSelf } from "./host-stub";
import { define, type Run } from "../src/workflow";
import { decodeStatus, type Status } from "../src/workflow-wire";
import { hex } from "../src/wire";
import type { ActorDefinition, ActorRequest } from "../src/index";

let clock = 0;
Date.now = () => clock;

const decoder = new TextDecoder();

function request(method: string, path: string, body: Uint8Array = new Uint8Array()): ActorRequest {
  return {
    method,
    path: `/wasmkeep-workflow/v1${path}`,
    headers: { "x-wasmkeep-caller": "t/app/main" },
    bytes: () => body,
    text: () => decoder.decode(body),
    json: <T>() => JSON.parse(decoder.decode(body)) as T,
  } as ActorRequest;
}

/** A fresh instance of `workflow`, started at `at`. */
function instance(workflow: (wf: Run) => string, at: number) {
  sqlite.install(":memory:");
  setSelf({ tenant: "t", class: "wf", name: "i" });
  const def: ActorDefinition = define((wf) => workflow(wf));
  def.init!();
  const fetch = (method: string, path: string, body?: Uint8Array) => {
    const r = def.fetch!(request(method, path, body)) as { status?: number; body?: unknown };
    return { status: r.status ?? 200, body: r.body };
  };
  clock = at;
  assert.equal(fetch("POST", "/start").status, 200);
  return {
    /** Runs the instance at `at`, as its alarm would. */
    run(at: number) {
      clock = at;
      def.alarm!();
    },
    /** Sends event `name` at `at`; the answer's status. */
    send(name: string, payload: string, at: number) {
      clock = at;
      return fetch("POST", `/event?name=${hex(new TextEncoder().encode(name))}`, new TextEncoder().encode(payload)).status;
    },
    status(): Status {
      const r = fetch("GET", "/status");
      assert.equal(r.status, 200);
      return decodeStatus(r.body as Uint8Array)!;
    },
  };
}

const show = (p: Uint8Array | undefined) => (p === undefined ? "timeout" : decoder.decode(p));

/** Two waits for `approved`: 100 ms, then 1 s. */
const twoWaits = (wf: Run) => `${show(wf.waitForEvent("approved", 100))} ${show(wf.waitForEvent("approved", 1_000))}`;

test("an event received after its wait's deadline does not satisfy it, and stays for the next wait", () => {
  const i = instance(twoWaits, 1_000);
  i.run(1_000); // the first wait's deadline: 1,100
  assert.equal(i.status().state, "waiting");
  // The alarm is late: the event comes first, after the deadline.
  assert.equal(i.send("approved", "late", 1_101), 200);
  i.run(1_102);
  assert.equal(i.status().state, "completed");
  assert.equal(decoder.decode(i.status().output), "timeout late");
});

test("an event received before its wait's deadline satisfies it, however late the run", () => {
  const i = instance(twoWaits, 1_000);
  i.run(1_000);
  assert.equal(i.send("approved", "in time", 1_050), 200);
  i.run(1_200); // past the deadline
  assert.deepEqual(i.status().waitingFor, ["approved"]);
  i.run(2_200); // the second wait times out
  assert.equal(decoder.decode(i.status().output), "in time timeout");
});

test("an elapsed sleep is done and no longer reported", () => {
  const i = instance((wf) => {
    wf.sleep("one", 100);
    wf.sleep("two", 500);
    return "slept";
  }, 1_000);
  i.run(1_000);
  assert.equal(i.status().wakeAt, 1_100);
  i.run(1_100);
  assert.equal(i.status().wakeAt, 1_600);
  const states = sqlite.query("SELECT state FROM wasmkeep_wf_step ORDER BY pos", []).values.map((r) => (r[0] as { val: unknown }).val);
  assert.deepEqual(states, ["done", "pending"]);
  // A sleep a runner before 0.13.1 left pending, behind a later position.
  sqlite.exec("UPDATE wasmkeep_wf_step SET state = 'pending' WHERE pos = 0", []);
  assert.equal(i.status().wakeAt, 1_600);
  i.run(1_600);
  assert.equal(decoder.decode(i.status().output), "slept");
});

test("event names the status cannot list are refused", () => {
  const i = instance((wf) => show(wf.waitForEvent("approved", 1_000)), 1_000);
  i.run(1_000);
  assert.equal(i.send("approval\npaid", "", 1_001), 400);
  assert.equal(i.send("", "", 1_001), 400);
  assert.equal(i.send("approved", "yes", 1_002), 200);
  i.run(1_003);
  assert.equal(decoder.decode(i.status().output), "yes");

  const bad = instance((wf) => show(wf.waitForEvent("approval\npaid", 1_000)), 1_000);
  bad.run(1_000);
  assert.equal(bad.status().state, "failed");
  assert.equal(bad.status().error, `event name "approval\\npaid": an event name must not be empty or contain a newline`);
});
