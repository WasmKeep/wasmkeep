// What the clients say of an answer (client-error-vectors.txt): each error's
// kind and text, the same in every SDK.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { install } from "./host-stub";
import * as kv from "../src/kv";
import { Client as Database } from "../src/db-client";
import type { DbError } from "../src/db-wire";
import * as queue from "../src/queue";
import { Client as Workflow, type WorkflowError } from "../src/workflow";
import { Client as Aggregate } from "../src/aggregate-client";
import type { AggregateError } from "../src/aggregate-state";
import { Admin } from "../src/shard-client";
import { Client as Directory } from "../src/directory-client";
import { DirectoryError } from "../src/directory-state";

/** Answers every call as a vector says. */
function answer(a: string): void {
  install(() => {
    if (a.startsWith("call:")) {
      const [, tag, ...detail] = a.split(":");
      throw { payload: { tag, val: detail.join(":") } };
    }
    const at = a.indexOf(" ");
    const status = a.slice(0, at);
    const headers: [string, string][] = status.endsWith("?") ? [["X-WasmKeep-Outcome", "unknown"]] : [];
    return { status: parseInt(status, 10), headers, body: new TextEncoder().encode(a.slice(at + 1)) };
  });
}

const clients: Record<string, (kind: string, a: string) => unknown> = {
  kv: (kind, a) => {
    if (a === "kind") throw new kv.KvError(kind as kv.KvError["kind"]);
    return new kv.Client("kv", 1).put("k", "v");
  },
  queue: () => new queue.Client("queue/jobs").send("m"),
  workflow: () => new Workflow("orders").status("o1"),
  "workflow-start": () => new Workflow("orders").start("o1"),
  "workflow-cancel": () => new Workflow("orders").cancel("o1"),
  aggregate: () => new Aggregate("t").read(["s"]),
  db: () => new Database("db/main").query("SELECT 1"),
  shard: () => new Admin("kv", "m").summary(),
  directory: () => new Directory("directory/d").entries(),
};

test("every client error has its kind and its text", () => {
  const text = readFileSync("../../crates/wasmkeep-sdk/src/client-error-vectors.txt", "utf8");
  const lines = text.split("\n").filter((l) => l !== "" && !l.startsWith("#"));
  assert(lines.length > 25);
  for (const line of lines) {
    const [client, a, kind, want] = line.split("|");
    answer(a);
    let error: Error | undefined;
    try {
      clients[client](kind, a);
    } catch (e) {
      error = e as Error;
    }
    assert(error, line);
    const got =
      client !== "directory"
        ? (error as kv.KvError | queue.QueueError | WorkflowError | AggregateError | DbError).kind
        : error instanceof DirectoryError
          ? String(error.status)
          : "call";
    assert.deepEqual([got, error.message], [kind, want], line);
  }
});
