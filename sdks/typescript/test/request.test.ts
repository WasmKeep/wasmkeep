// The request helpers (ADR 0023): `caller` never takes a value the host
// does not send for the front, `scheme` reads the first X-Forwarded-Proto
// value only, and `unavailable` keeps a call's detail from the client.

import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { CallError } from "../src/errors";
import { joined } from "../src/broadcast-client";
import { acceptChannels, caller, encodeName, handOff, host, isChannel, isChannelHandshake, isWebSocket, parseCaller, scheme, unavailable, type ActorRequest, type ActorResponse } from "../src/request";

function request(headerList: [string, string][], authority?: string): ActorRequest {
  return {
    method: "GET",
    path: "/",
    headers: Object.fromEntries(headerList),
    headerList,
    authority,
    bytes: () => new Uint8Array(),
    text: () => "",
    json: <T>() => ({}) as T,
  };
}

test("the front is exactly tenant/_front/main", () => {
  assert.deepEqual(parseCaller("default/_front/main"), { kind: "front" });
  assert.deepEqual(parseCaller("acme/_front/main"), { kind: "front" });
  for (const odd of [
    "default/_front/main/x",
    "default/_front/other",
    "default/_front/",
    "default/_front",
    "/_front/main",
    "default/_Front/main",
    "default/_front/main%20",
    "_front/main",
  ]) {
    assert(parseCaller(odd).kind !== "front", odd);
  }
});

test("an actor is its address with the name decoded", () => {
  assert.deepEqual(parseCaller("default/room/lobby"), {
    kind: "actor",
    address: { tenant: "default", class: "room", name: "lobby" },
  });
  assert.deepEqual(parseCaller("acme/kv/a%2Fb%20c"), {
    kind: "actor",
    address: { tenant: "acme", class: "kv", name: "a/b c" },
  });
  assert.deepEqual(parseCaller("acme/kv/a/b"), {
    kind: "actor",
    address: { tenant: "acme", class: "kv", name: "a/b" },
  });
});

test("absent or malformed is outside", () => {
  assert.deepEqual(parseCaller(undefined), { kind: "outside" });
  for (const odd of [
    "",
    "default",
    "default/room",
    "default/room/",
    "/room/lobby",
    "default//lobby",
    "default/Room/lobby",
    "default/9room/lobby",
    "default/room/bad%zz",
    "default/room/bad%2",
    "default/room/%ff",
  ]) {
    assert.deepEqual(parseCaller(odd), { kind: "outside" }, odd);
  }
});

test("caller reads the first caller header", () => {
  assert.deepEqual(caller(request([])), { kind: "outside" });
  assert.deepEqual(caller(request([["x-wasmkeep-caller", "default/_front/main"]])), { kind: "front" });
  assert.deepEqual(
    caller(
      request([
        ["x-wasmkeep-caller", "default/room/a"],
        ["x-wasmkeep-caller", "default/_front/main"],
      ]),
    ).kind,
    "actor",
  );
});

test("scheme reads the first X-Forwarded-Proto value", () => {
  const s = (...values: string[]) => scheme(request(values.map((v) => ["x-forwarded-proto", v])));
  assert.equal(s(), "http");
  assert.equal(s("https"), "https");
  assert.equal(s("HTTPS"), "https");
  assert.equal(s(" https , http"), "https");
  assert.equal(s("http, https"), "http");
  assert.equal(s("http", "https"), "http");
  assert.equal(s("https", "http"), "https");
  assert.equal(s(""), "http");
  assert.equal(s("httpsx"), "http");
});

test("host is the request's authority", () => {
  assert.equal(host(request([], "shop.example")), "shop.example");
  assert.equal(host(request([["host", "spoofed"]])), undefined);
});

test("unavailable is 503 for failed and timeout, without the detail", () => {
  for (const e of [new CallError("failed", "front busy: too many"), new CallError("timeout", "timeout")]) {
    const r = unavailable(e) as { status: number; headers: Record<string, string>; body: string };
    assert.equal(r.status, 503);
    assert.equal(r.headers["retry-after"], "1");
    assert(!r.body.includes("busy"));
  }
  for (const e of [new CallError("invalid-address", "secret"), new CallError("reentrant", "x"), new Error("secret")]) {
    const r = unavailable(e) as { status: number; headers?: Record<string, string>; body: string };
    assert.equal(r.status, 500);
    assert.equal(r.headers?.["retry-after"], undefined);
    assert(!r.body.includes("secret"));
  }
});

test("isWebSocket reads the host's mark only", () => {
  assert.equal(isWebSocket(request([["x-wasmkeep-upgrade", "websocket"]])), true);
  assert.equal(isWebSocket(request([["upgrade", "websocket"]])), false);
  assert.equal(isWebSocket(request([])), false);
});

test("handOff names the actor in three headers, the name encoded as the host decodes it", () => {
  const r = handOff("room", "lobby 1/a%\u00e9", "/ws?user=alice") as {
    status: number;
    headers: Record<string, string>;
  };
  assert.equal(r.status, 426);
  assert.equal(r.headers["x-wasmkeep-handoff-class"], "room");
  // The same vector as the Rust SDK and the host's decoder (ADR 0027).
  assert.equal(r.headers["x-wasmkeep-handoff-name"], "lobby%201%2Fa%25%C3%A9");
  assert.equal(r.headers["x-wasmkeep-handoff-path"], "/ws?user=alice");
  assert.equal(encodeName("Az09-._~!*'()"), "Az09-._~%21%2A%27%28%29");
});

test("a header is found without case, in the list or the record", () => {
  const fromList = request([["X-WasmKeep-Caller", "default/_front/main"]]);
  assert.deepEqual(caller(fromList), { kind: "front" });
  const fromRecord = { ...request([]), headerList: undefined, headers: { "X-WasmKeep-Caller": "default/_front/main" } };
  assert.deepEqual(caller(fromRecord), { kind: "front" });
});

test("a request reads as in every SDK (request-vectors.txt)", () => {
  const text = readFileSync("../../crates/wasmkeep-sdk/src/request-vectors.txt", "utf8");
  const lines = text.split("\n").filter((l) => l !== "" && !l.startsWith("#"));
  assert(lines.length > 50);
  for (const line of lines) {
    const [what, given, want] = line.split("|");
    const pairs = given.split(" ;; ").filter((h) => h.includes(": "));
    const req = request(pairs.map((h) => [h.slice(0, h.indexOf(": ")), h.slice(h.indexOf(": ") + 2)]));
    let got: string;
    if (what === "scheme") got = scheme(req);
    else if (what === "caller") {
      const who = caller(req);
      got = who.kind;
      if (who.kind === "actor") {
        const { tenant, class: cls, name } = who.address;
        got = `actor ${tenant} ${cls} ${[...new TextEncoder().encode(name)].map((b) => b.toString(16).padStart(2, "0")).join("")}`;
      }
    } else {
      const r = unavailable(new CallError(given, "why")) as { status: number; headers?: Record<string, string>; body: string };
      got = `${r.status} ${r.headers?.["retry-after"] ?? "-"} ${r.body.replace(/\n$/, "")}`;
    }
    assert.equal(got, want, line);
  }
});

test("an upgrade is answered as in every SDK that writes fronts (front-vectors.txt)", () => {
  const text = readFileSync("../../crates/wasmkeep-sdk/src/front-vectors.txt", "utf8");
  const lines = text.split("\n").filter((l) => l !== "" && !l.startsWith("#"));
  assert(lines.length > 30);
  const pairs = (list: string) =>
    list.split(" ;; ").filter((h) => h.includes(": ")).map((h): [string, string] => [h.slice(0, h.indexOf(": ")), h.slice(h.indexOf(": ") + 2)]);
  const words = (list: string) => list.split(" ").filter((w) => w !== "");
  type Said = { status: number; headers?: Record<string, string>; headerList?: [string, string][]; body?: string };
  const of = (r: ActorResponse) => {
    const { status, headers = {}, headerList = [], body = "" } = r as Said;
    const ours = [...Object.entries(headers), ...headerList].filter(([n]) => n.startsWith("x-wasmkeep-"));
    return { status, ours, body: body.replace(/\n$/, "") };
  };
  const said = (r: ActorResponse) => {
    const { status, ours, body } = of(r);
    return `${status}|${ours.map(([n, v]) => `${n}: ${v}`).join(" ;; ")}|${body}`;
  };
  const faults: string[] = [];
  for (const line of lines) {
    const [what, ...f] = line.split("|");
    let got: string, want: string;
    assert(["upgrade", "hand-off", "accept", "join"].includes(what), line);
    try {
      if (what === "upgrade") {
        const req = request(pairs(f[0]));
        want = f[1];
        got = isWebSocket(req) ? "websocket" : isChannelHandshake(req) ? "channels" : isChannel(req) ? "channel" : "-";
      } else if (what === "hand-off") {
        want = f.slice(3).join("|");
        got = said(handOff(f[0], f[1], f[2]));
      } else if (what === "accept") {
        want = f.slice(3).join("|");
        got = said(acceptChannels(request(pairs(f[0])), words(f[1]), words(f[2])));
      } else {
        want = f[3];
        const [e, n] = f[2] === "-" ? [] : f[2].split(" ").map(BigInt);
        got = of(joined(f[0], f[1], e === undefined ? undefined : { e, n })).ours.map(([, v]) => v).join(" ");
      }
    } catch (e) {
      got = "an error";
      want = f[f.length - 1];
    }
    if (got !== want) faults.push(`${line}\n  got ${got}`);
  }
  assert.equal(faults.join("\n"), "");
});
