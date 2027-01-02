// The workflow runner over real SQLite, its clock set by each test: when a
// wait takes an event, what the status reports after sleeps, and which
// event names are accepted. The Rust runner's tests (workflow.rs) check the
// same rules.

import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import assert from "node:assert/strict";
import * as sqlite from "./directory-storage-stub";
import { setSelf } from "./host-stub";
import * as alarms from "./room-alarms-stub";
import { define, type Run } from "../src/workflow";
import { decodeStatus, type Status } from "../src/workflow-wire";
import { storage } from "../src/storage";
import { WORKFLOW } from "../src/forms";
import { RECORD } from "../src/schema";
import { hex } from "../src/wire";
import type { ActorDefinition, ActorRequest } from "../src/index";

let clock = 0;
let clockReads = 0;
Date.now = () => {
  clockReads++;
  return clock;
};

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

test("finished positions replay without reading the clock", () => {
  let attempts = 0;
  const i = instance((wf) => {
    const start = clock;
    clockReads = 0;
    for (let n = 0; n < 32; n++) {
      assert.equal(wf.step("x", () => {
        clock++;
        return n;
      }), n);
    }
    assert.equal(clockReads, start === 1_000 ? 32 : 0);
    wf.sleep("pause", 100);
    assert.equal(wf.waitForEvent("answer", 50), undefined);
    if (start > 1_182) assert.equal(clockReads, 0);
    wf.step("retry", () => {
      if (++attempts === 1) {
        assert.equal(alarms.getAlarm(), 2_182n);
        clock = 1_200;
        throw new Error("again");
      }
    });
    return "done";
  }, 1_000);
  for (const [now, wake] of [[1_000, 1_132], [1_131, 1_132], [1_132, 1_182], [1_182, 2_200], [2_199, 2_200]] as const) {
    i.run(now);
    assert.equal(alarms.getAlarm(), BigInt(wake));
  }
  i.run(2_200);
  const rows = storage.query("SELECT next_attempt_at FROM wasmkeep_wf_step ORDER BY pos");
  for (let n = 0; n < 32; n++) assert.equal(Number(rows[n].next_attempt_at), 2_000 + n);
  assert.equal(attempts, 2);
  assert.equal(i.status().state, "completed");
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

// ---- whose values an instance has (docs/adr/0066)

type Marks = [string, number][] | null;
const INSTANCE = "INSERT INTO wasmkeep_wf (id, status, run_id, input, created_at, updated_at) VALUES (1, 'running', 'r', x'31', 1, 1)";
const one = (sql: string) => Number(Object.values(storage.query(sql)[0])[0]);
const marks = (): Marks =>
  one("SELECT count(*) FROM sqlite_master WHERE name = 'wasmkeep_schema'") === 0
    ? null
    : storage.query("SELECT pattern, version FROM wasmkeep_schema WHERE pattern LIKE 'workflow.values.%' ORDER BY pattern").map((r) => [String(r.pattern), Number(r.version)]);

/** A workflow class on an empty database, by what its caller gets. */
function flow(workflow: (wf: Run, input: Uint8Array) => string) {
  sqlite.install(":memory:");
  alarms.clearAlarm();
  clock = 1_000;
  const def: ActorDefinition = define(workflow);
  const ask = (method: string, path: string): { status: number; body: unknown } => {
    const r = def.fetch!(request(method, path, new TextEncoder().encode("1"))) as { status?: number; body?: unknown };
    return { status: r.status ?? 200, body: r.body };
  };
  return { def, ask };
}

test("an instance opens only with the SDK of its values: its init, its answers and its runs", () => {
  const { cases } = JSON.parse(readFileSync("../../conformance/schema/workflow-values.json", "utf8")) as {
    cases: { name: string; before: Marks; instance: boolean; typescript: Marks | "refuses" }[];
  };
  assert.equal(cases.length, 10);
  for (const c of cases) {
    const { def, ask } = flow(() => assert.fail("it ran"));
    for (const t of WORKFLOW.tables) storage.exec(t.ddl);
    if (c.before) storage.exec(RECORD);
    for (const row of c.before ?? []) storage.exec("INSERT INTO wasmkeep_schema VALUES (?, ?)", ...row);
    if (c.instance) storage.exec(INSTANCE);
    const changes = () => one("SELECT total_changes()");
    const had = changes();
    if (c.typescript !== "refuses") {
      def.init!();
      // To open an actor writes nothing about values.
      assert.deepEqual([marks(), changes()], [c.before, had], c.name);
      assert.equal(ask("POST", "/start").status, 200, c.name);
      assert.deepEqual(marks(), c.typescript, c.name);
      continue;
    }
    assert.throws(() => def.init!(), /another name/, c.name);
    // The host starts a class without its init after a replacement of the
    // actor that was broken off: nothing is read or written then either.
    for (const [method, path] of [["POST", "/start"], ["GET", "/status"], ["POST", "/event?name=61"], ["POST", "/cancel"]]) {
      const r = ask(method, path);
      assert.equal(r.status, 500, path);
      assert(String(r.body).includes("another name"));
    }
    def.alarm!();
    assert.deepEqual([marks(), changes()], [c.before, had], c.name);
    // Not at once again: only another build can read it.
    assert.equal(alarms.getAlarm(), BigInt(clock + 300_000));
  }
});

test("the mark and the first instance are one durable write", () => {
  const { def, ask } = flow(() => "");
  def.init!();
  assert.deepEqual(marks(), []);
  // A write that fails half way leaves neither.
  storage.exec("CREATE TRIGGER no BEFORE INSERT ON wasmkeep_wf BEGIN SELECT raise(ABORT, 'disk'); END");
  assert.equal(ask("POST", "/start").status, 500);
  assert.deepEqual([marks(), one("SELECT count(*) FROM wasmkeep_wf")], [[], 0]);
  storage.exec("DROP TRIGGER no");
  const before = sqlite.commits;
  assert.equal(ask("POST", "/start").status, 200);
  assert.equal(sqlite.commits, before + 1);
  assert.deepEqual(marks(), [["workflow.values.typescript", 1]]);
});

test("an instance of a release before the mark is nobody's", () => {
  // 0.27 for one language opened the actor, and after a rollback 0.26 for
  // the other started an instance.
  const { def, ask } = flow((_wf, input) => decoder.decode(input));
  def.init!();
  storage.exec(INSTANCE);
  def.init!();
  assert.deepEqual(marks(), []);
  def.alarm!();
  assert.equal(decoder.decode(decodeStatus(ask("GET", "/status").body as Uint8Array)!.output), "1");
});

test("a class says that it is too old, and never that there is no such instance", () => {
  const { def, ask } = flow(() => "");
  def.init!();
  assert.equal(ask("POST", "/start").status, 200);
  const lines = readFileSync("../../conformance/patterns/helpers-0.27.0.txt", "utf8").split("\n").filter((l) => l.startsWith("unknown|workflow|"));
  for (const [, , line, status, body] of lines.map((l) => l.split("|"))) {
    const [method, path] = line.split(" ");
    const r = def.fetch!({ ...request(method, ""), path }) as { status: number; body: string };
    assert.deepEqual([r.status, hex(new TextEncoder().encode(r.body))], [Number(status), body], line);
    assert.equal(ask("GET", "/status").status, 200);
  }
  assert.equal(lines.length, 3);
});
