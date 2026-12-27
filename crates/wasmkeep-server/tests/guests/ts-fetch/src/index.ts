// A test guest for crates/wasmkeep-server/tests/fetch_langs.rs: the
// TypeScript SDK's `http.fetch` and `http.fetchAll` behind the same routes
// as the Rust test-actor's, on QuickJS and on StarlingMonkey.
//
// GET /fetch?url=U&send=N fetches U (percent-encoded) with a 5 s timeout
// and a 4096-byte limit: a GET, or a POST of N bytes of `x` when N > 0.
// It answers `STATUS:BODY`, or `error: ...`.
//
// GET /fetch-all?u=I&u=... (each I percent-encoded `N URL`) sends those
// requests with `http.fetchAll`, and answers one line each, as /fetch
// words it; with seq=1, one `http.fetch` after the other instead.
//
// GET /count answers how many times it ran in this instance; GET /large
// answers 16 MiB, for a caller that leaves after the head. GET /throw
// throws an object with a secret field, which no answer may show.
//
// /sdk/... is the behaviour script of every SDK (script.ts), and /pg/...,
// /mysql/..., /redis/... and /nats/... the connectors' questions (pg.ts, ...),
// and /room/... a big room's (room.ts).

import * as streams from "@wasmkeep/sdk/http-stream";
import { defineActor, http, storage } from "@wasmkeep/sdk";
import * as mysql from "./mysql";
import * as nats from "./nats";
import * as s3 from "./s3";
import * as pg from "./pg";
import * as redis from "./redis";
import * as room from "./room";
import { fill, script } from "./script";

/** The query's values of `name`, decoded. */
function params(path: string, name: string): string[] {
  const query = path.split("?")[1] ?? "";
  return query
    .split("&")
    .filter((p) => p.startsWith(`${name}=`))
    .map((p) => decodeURIComponent(p.slice(name.length + 1).replace(/\+/g, " ")));
}

function request(send: number, url: string): http.FetchRequest {
  const r: http.FetchRequest = { url, timeoutMs: 5000, limit: 4096 };
  if (send > 0) {
    r.method = "POST";
    r.body = "x".repeat(send);
  }
  return r;
}

function line(r: http.FetchResult): string {
  return r.ok ? `${r.response.status}:${r.response.text()}` : `error: ${r.error.message}`;
}

let count = 0;
export default defineActor({
  init() {
    storage.exec("CREATE TABLE IF NOT EXISTS t (k TEXT PRIMARY KEY, v)");
  },
  alarm() {
    storage.exec("INSERT OR REPLACE INTO t VALUES ('fired', 1)");
  },
  websocket: { message: fill },
  fetch(req) {
    const [path, query] = req.path.split("?");
    if (path.startsWith("/sdk/")) return script(req, path.slice(5), (query ?? "").slice("url=".length));
    const [, route, question] = path.split("/");
    if (route === "pg") return pg.answer(question, query ?? "");
    if (route === "room") return room.answer(question, query ?? "");
    if (route === "s3") return s3.answer(question);
    if (route === "nats") return nats.answer(question, query ?? "");
    if (route === "redis") return redis.answer(question, query ?? "");
    if (route === "mysql") return mysql.answer(question, query ?? "");
    if (req.method !== "GET") return { status: 404, body: "GET only\n" };
    if (path === "/count") return String(++count);
    if (path === "/large") return new Uint8Array(16 * 1024 * 1024);
    if (path === "/throw") throw { message: "refused", token: "secret-token-1234" };
    if (path === "/stream") {
      const url = params(req.path, "url")[0];
      try {
        const r = streams.open(url, { timeoutMs: 350, limit: 4096 });
        try {
          if (url.endsWith("/events")) {
            let text = `${r.status}:${r.headers.get("x-test")}:`;
            for (const e of r.events()) text += `${e.event}|${e.data}|${e.id}|${e.retry};`;
            return text;
          }
          let length = 0;
          for (let b; (b = r.read()); ) length += b.length;
          return String(length);
        } finally { r.close(); }
      } catch (err) {
        const e = err as streams.StreamError;
        return `${e.kind} ${e.sent} ${e.bytesRead}`;
      }
    }
    if (path === "/fetch") {
      const send = Number(params(req.path, "send")[0] ?? "0");
      const r = request(send, params(req.path, "url")[0] ?? "");
      try {
        const got = http.fetch(r.url, r);
        if (params(req.path, "outcome").length) return got.truncated ? "cut" : "whole";
        return `${got.status}:${got.text()}`;
      } catch (e) {
        if (params(req.path, "outcome").length && e instanceof http.FetchError) return `${e.kind} ${e.sent}`;
        return `error: ${(e as Error).message}`;
      }
    }
    if (path === "/fetch-all") {
      const batch = params(req.path, "u").map((item) => {
        const at = item.indexOf(" ");
        return request(Number(item.slice(0, at)), item.slice(at + 1));
      });
      let results: http.FetchResult[];
      if (params(req.path, "seq").length > 0) {
        results = batch.map((r) => {
          try {
            return { ok: true, response: http.fetch(r.url, r) } as const;
          } catch (e) {
            return { ok: false, error: e as http.FetchError } as const;
          }
        });
      } else {
        results = http.fetchAll(batch);
      }
      return results.map((r) => `${line(r)}\n`).join("");
    }
    return { status: 404, body: "no route\n" };
  },
});
