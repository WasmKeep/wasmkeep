// U+FEFF at the start of a UTF-8 field is data, including in a refusal.
import { test } from "node:test";
import assert from "node:assert/strict";
import { actors } from "../src/actors";
import { Client } from "../src/workflow-client";
import { install } from "./host-stub";
import { Fields, IncomingBody, respond } from "./http-stub";
import { toRequest } from "../src/handler";
import { fetch } from "../src/http";
import * as blobs from "../src/blobs";
import * as redis from "../src/redis";
import * as nats from "../src/nats";
import { decodeReply, DbError } from "../src/db-wire";
import { classifyFailure } from "../src/problem";
import { Writer, lossy, toBytes } from "../src/wire";
import { decodeAutoStatus } from "../src/shard-auto";
import { decodeAnswer } from "../src/shard-operator";
import { decodeKeeperStatus } from "../src/shard-state";
import { decodeShardView } from "../src/shard-view";
import { answerError } from "../src/shard-client";

const marked = "\uFEFFbusy";
const body = toBytes(marked);
const empty = new Uint8Array();

test("incoming body and headers preserve U+FEFF", () => {
  respond(body);
  const req = toRequest({
    headers: () => new Fields([["x-key", body]]),
    method: () => ({ tag: "post" }),
    pathWithQuery: () => "/",
    authority: () => undefined,
    consume: () => new IncomingBody(),
  } as unknown as Parameters<typeof toRequest>[0]);
  assert.deepEqual([req.text(), req.fields!.get("x-key")], [marked, marked]);
});

test("actor and HTTP replies preserve U+FEFF", () => {
  install(() => ({ status: 200, headers: [], body }));
  respond(body);
  assert.deepEqual([actors.call("a/b").text(), fetch("http://x.test/").text()], [marked, marked]);
});

test("blob, Redis and NATS text preserve U+FEFF", () => {
  blobs.put("value", marked);
  assert.deepEqual([
    blobs.get("value")!.text(), redis.asString({ tag: "bulk", val: body }), nats.text({ headers: [], payload: body }),
  ], [marked, marked, marked]);
});

test("refusals preserve U+FEFF even when trimmed", () => {
  const padded = toBytes(" " + marked + "\n");
  assert.equal(lossy(padded), marked);
  assert.throws(() => decodeReply(400, padded, []), (e) => e instanceof DbError && e.detail === marked);
  install(() => ({ status: 400, headers: [], body: padded }));
  assert.throws(() => new Client("wf").status("x"), { message: "refused (400): " + marked });
  assert.deepEqual(classifyFailure({ status: 400, headers: {}, body }), { kind: "plain", status: 400, text: marked });
  assert.equal(answerError(409, padded).kind, "refused");
});

test("shard identities and reports preserve U+FEFF", () => {
  const zeros = (n: number) => {
    const w = new Writer();
    for (let i = 0; i < n; i++) w.u64(0);
    return w;
  };
  const view = decodeShardView(zeros(6).u64(1).bytes(body).finish());
  const keeper = decodeKeeperStatus(zeros(5).bytes(body).bytes(body).finish());
  const auto = decodeAutoStatus(zeros(1).bytes(empty).bytes(empty).u64(0).u64(0).u64(0).bytes(body).finish());
  const report = decodeAnswer(zeros(4).bytes(empty).bytes(empty).bytes(body).finish());
  assert.deepEqual([view.incarnation, keeper.directory, keeper.incarnation, auto.found, report.waits], Array(5).fill(marked));
});
