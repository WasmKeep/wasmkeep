import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { verify, WebhookError, type Format } from "../src/webhook";
import { stub } from "./webhook-stub";

test("webhook vectors cross the host boundary intact", () => {
  const text = readFileSync("../../crates/wasmkeep-sdk/src/webhook/verify-vectors.txt", "utf8");
  for (const line of text.trimEnd().split("\n").slice(1)) {
    const [name, form, raw, pairs, keys, , seconds, result, id, time] = line.split("|");
    const body = Uint8Array.from(raw.match(/../g)!, b => parseInt(b, 16));
    const fields = pairs ? pairs.split(";").map(p => p.split(":") as [string, string]) : [];
    const format: Format = form === "standard" ? { format: form } : { format: form as "hex" | "timestamped", header: "x-sig" };
    const tolerance = seconds ? Number(seconds) : undefined;
    stub.error = result === "ok" ? "" : result;
    stub.result = { id: id || undefined, timestamp: time ? BigInt(time) : undefined };
    const call = () => verify(body, fields, keys.split(";"), format, tolerance);
    if (stub.error) assert.throws(call, (e: unknown) => e instanceof WebhookError && e.kind === result, name);
    else assert.deepEqual(call(), stub.result, name);
    const headers = fields.map(([k, v]) => [k, new TextEncoder().encode(v)]);
    const scheme = form === "standard" ? { tag: form } : { tag: form, val: "x-sig" };
    assert.deepEqual(stub.args, [body, headers, keys.split(";"), scheme, tolerance], name);
  }
});
