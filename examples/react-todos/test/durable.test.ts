// Each change is durable before its answer: a node that dies after "saved" was said has
// lost nothing of it. The other pages are told after that, so what they load is saved too.
import assert from "node:assert/strict";
import { test } from "node:test";
import todos from "../src/todos";
import { asked } from "./sdk-stub";

function answered(method: string, path: string, body = "") {
  asked.length = 0;
  const request = { method, path, json: () => JSON.parse(body) };
  const answer = todos.fetch!(request as unknown as Parameters<NonNullable<typeof todos.fetch>>[0]);
  return { status: (answer as { status: number }).status, asked: [...asked] };
}

test("a change is flushed before the pages are told, and before it is answered", () => {
  assert.deepEqual(answered("POST", "/", '{"text":"milk"}'), { status: 201, asked: ["INSERT", "flush", "publish"] });
  assert.deepEqual(answered("POST", "/1/toggle"), { status: 200, asked: ["UPDATE", "flush", "publish"] });
  assert.deepEqual(answered("DELETE", "/1"), { status: 204, asked: ["DELETE", "flush", "publish"] });
  assert.deepEqual(answered("GET", "/"), { status: 200, asked: ["SELECT"] });
});
