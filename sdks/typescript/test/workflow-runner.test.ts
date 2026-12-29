// The workflow runner over real SQLite, its clock set by each test: when a
// wait takes an event, what the status reports after sleeps, and which
// event names are accepted. The Rust runner's tests (workflow.rs) check the
// same rules.

import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import assert from "node:assert/strict";
import * as sqlite from "./directory-storage-stub";
import { setSelf } from "./host-stub";
import { define, type Run } from "../src/workflow";
import { decodeStatus, type Status } from "../src/workflow-wire";
import { storage } from "../src/storage";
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

test("a leading U+FEFF distinguishes event names in both directions", () => {
  const marked = "\uFEFFapproved";
  const i = instance((wf) => show(wf.waitForEvent("approved", 100)) + show(wf.waitForEvent(marked, 100)), 0);
  i.run(0);
  assert.equal(i.send(marked, "B", 1), 200);
  i.run(2);
  assert.deepEqual(i.status().waitingFor, ["approved"]);
  assert.equal(i.send("approved", "A", 3), 200);
  i.run(4);
  assert.equal(decoder.decode(i.status().output), "AB");
});

for (const large of [true, false]) {
  test(large ? "status and replay across 17 MiB of results" : "small histories stay batched", () => {
    const n = large ? 17 : 100;
    const size = large ? 1024 * 1024 : 16;
    const i = instance((wf) => {
      let total = 0;
      for (let pos = 0; pos < n; pos++) {
        const value = wf.step("x", () => assert.fail("a recorded step ran again")) as string;
        total += value.length;
      }
      return String(total);
    }, 0);
    const result = new TextEncoder().encode(JSON.stringify("a".repeat(size)));
    for (let pos = 0; pos < n; pos++) {
      storage.exec("INSERT INTO wasmkeep_wf_step(pos,name,kind,state,result) VALUES (?, 'x','step','done',?)", pos, result);
    }
    const query = storage.query;
    let reads = 0;
    storage.query = (sql, ...args) => {
      const rows = query(sql, ...args);
      if (sql.includes("wasmkeep_wf_step")) reads++;
      let bytes = 1024;
      for (const row of rows) {
        bytes += 64;
        for (const v of Object.values(row))
          bytes += 48 + (v instanceof Uint8Array ? v.length : typeof v === "string" ? new TextEncoder().encode(v).length : 0);
      }
      if (bytes > 16 * 1024 * 1024) throw new Error("history exceeded the SQL result cap");
      return rows;
    };
    try {
      assert.equal(i.status().positions, n);
      reads = 0;
      i.run(1);
      if (!large) assert(reads <= 2);
      assert.equal(decoder.decode(i.status().output), String(n * size));
    } finally {
      storage.query = query;
    }
  });
}

test("large fields keep empty events and old timeouts distinct", () => {
  const name = "x".repeat(4 * 1024 * 1024 - 1) + "é";
  const i = instance((wf) => {
    const empty = wf.waitForEvent(name, 1);
    const oldTimeout = wf.waitForEvent(name, 1);
    return empty?.length === 0 && oldTimeout === undefined ? "ok" : "wrong payload";
  }, 0);
  storage.exec("INSERT INTO wasmkeep_wf_step(pos,name,kind,state,result) VALUES (0,?,'event','done',x''),(1,?,'event','done',NULL)", name, name);
  i.run(1);
  assert.equal(decoder.decode(i.status().output), "ok");
});

test("a failed page read retries without running the recorded step", () => {
  let calls = 0;
  const i = instance((wf) => {
    for (let pos = 0; pos <= 1024; pos++) wf.step("x", () => ++calls);
    return "done";
  }, 0);
  for (let pos = 0; pos <= 1024; pos++) {
    storage.exec("INSERT INTO wasmkeep_wf_step(pos,name,kind,state,result) VALUES (?, 'x','step','done',x'31')", pos);
  }
  const query = storage.query;
  storage.query = (sql, ...args) => {
    if (sql.includes("wasmkeep_wf_step") && args[0] === 1024) throw new Error("page unavailable");
    return query(sql, ...args);
  };
  try {
    i.run(1);
  } finally {
    storage.query = query;
  }
  assert.equal(i.status().state, "running");
  i.run(2);
  assert.equal(decoder.decode(i.status().output), "done");
  assert.equal(calls, 0);
});

test("workflow input replays after reopening SQLite at the SQL result limit", () => {
  const dir = mkdtempSync(join(tmpdir(), "wf-"));
  const path = join(dir, "actor.db");
  const query = storage.query;
  const limit = 16 << 20;
  const input = new Uint8Array(limit - 256);
  input.fill(97);
  input[input.length - 1] = 98;
  sqlite.install(path);
  setSelf({ tenant: "t", class: "wf", name: "large" });
  try {
    const first = define(() => "unexpected");
    first.init!();
    assert.equal((first.fetch!(request("POST", "/start", input)) as { status: number }).status, 200);
    sqlite.close();
    sqlite.install(path);
    storage.query = (sql, ...args) => {
      const rows = query(sql, ...args);
      let bytes = 80;
      for (const column of Object.keys(rows[0] ?? {})) bytes += 40 + column.length;
      for (const row of rows) {
        bytes += 64;
        for (const v of Object.values(row))
          bytes += 48 + (v instanceof Uint8Array ? v.length : typeof v === "string" ? new TextEncoder().encode(v).length : 0);
      }
      if (bytes > limit) throw new Error("workflow input exceeded the SQL result cap");
      return rows;
    };
    const next = define((_, bytes) => {
      assert.deepEqual(bytes, input);
      return "done";
    });
    next.init!();
    next.alarm!();
    const response = next.fetch!(request("GET", "/status")) as { body: Uint8Array };
    assert.equal(decoder.decode(decodeStatus(response.body as Uint8Array)!.output), "done");
  } finally {
    storage.query = query;
    sqlite.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("workflow input over the limit is refused before insertion", () => {
  sqlite.install(":memory:");
  const def = define(() => "unexpected");
  def.init!();
  const response = def.fetch!(request("POST", "/start", new Uint8Array((16 << 20) - 255))) as { status: number };
  assert.equal(response.status, 413);
  assert.equal(storage.query("SELECT id FROM wasmkeep_wf").length, 0);
});
