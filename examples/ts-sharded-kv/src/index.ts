// A sharded key-value store, with its app in TypeScript: an HTTP API over the
// SDK's mapped `kv` client and `shard.Admin`. The shards, their keeper and the
// directory are the ready components of a release (`sharded-kv.wasm`,
// `directory.wasm`), deployed as classes `kv` and `directory`.
//
// The map `users`:
//
// - `PUT /kv/<key>`: stores the body; answers the version.
// - `GET /kv/<key>`: the value; 404 if absent.
// - `DELETE /kv/<key>`: `1` if it was there, else `0`.
// - `GET /kv?prefix=P`: the keys, one per line, at most 1,000.
//
// Administration (open here: put the app's own access check in front of it
// before exposing it):
//
// - `POST /admin/setup?n=N`: makes the map with N shards; answers their count.
// - `POST /admin/split?lo=L&at=A`, `POST /admin/merge?lo=L&keep=left|right`:
//   start a change; answer its number.
// - `POST /admin/cancel?op=N`: cancels that change, if it is in progress.
// - `POST /admin/auto`: from now on the map splits and merges by itself.
// - `GET /admin/status`: `idle <shards>` or `busy <op>`, then `<shard> <rows>`
//   per shard.
// - `POST /admin/check?highest=H`, `POST /admin/repair?highest=H`: after a
//   restore, with the map held: the report's lines, what to do next, then `clean`
//   or `not clean`. The next repair takes what is after `accept: ` as its body, and
//   what is after `again: ` as `&again=`.
import { defineActor, kv, shard, type ActorRequest, type ActorResponse } from "@wasmkeep/sdk";

// The shape that `setup(2)` makes: a client asks the directory only once a
// shard says that a key has moved.
const users = kv.Client.onMap("kv", "users").route({ kind: "shape", count: 2 });
const admin = new shard.Admin("kv", "users");
// Checks and repairs the map after a restore: `map-operator.wasm` of a release.
const operator = new shard.Operator("kv", "users");

function param(query: string, name: string): string | undefined {
  return query.split("&").map((p) => p.split("=")).find(([k]) => k === name)?.[1];
}
/** An unsigned decimal, or `undefined`. Points of the map are 64-bit. */
function number(query: string, name: string): bigint | undefined {
  const value = param(query, name);
  return value !== undefined && /^[0-9]+$/.test(value) ? BigInt(value) : undefined;
}
const hex = (b: Uint8Array): string => [...b].map((x) => x.toString(16).padStart(2, "0")).join("");
const unhex = (s = ""): Uint8Array => Uint8Array.from(s.match(/../g) ?? [], (x) => parseInt(x, 16));
const text = (status: number, body: string): ActorResponse => ({ status, body });

function keys(req: ActorRequest, key: string): ActorResponse {
  switch (req.method) {
    case "PUT": return text(200, `${users.put(key, req.bytes() ?? "")}\n`);
    case "GET": {
      const entry = users.get(key);
      return entry ? { status: 200, body: entry.value } : text(404, "no such key\n");
    }
    case "DELETE": return text(200, users.delete(key) ? "1\n" : "0\n");
    default: return text(405, "use GET, PUT or DELETE\n");
  }
}

function administer(op: string, query: string, body: string): ActorResponse {
  const lo = number(query, "lo") ?? 0n;
  switch (op) {
    case "setup": return text(200, `${admin.setup(number(query, "n") ?? 1n)}\n`);
    case "split": {
      const at = number(query, "at");
      return at === undefined ? text(400, "give at\n") : text(200, `${admin.split(lo, at)}\n`);
    }
    case "merge": {
      const keep = param(query, "keep");
      return keep === "left" || keep === "right"
        ? text(200, `${admin.merge(lo, keep)}\n`)
        : text(400, "give keep=left or keep=right\n");
    }
    case "cancel": return text(200, `${admin.cancel(number(query, "op") ?? 0n)}\n`);
    case "auto": return text(200, `${admin.auto(shard.defaultPolicy()).state}\n`);
    case "status": {
      const { keeper, shards } = admin.status();
      const head = keeper.current ? `busy ${keeper.current.op}` : `idle ${shards.length}`;
      return text(200, [head, ...shards.map((s) => `${s.shard} ${s.rows ?? "-"}`), ""].join("\n"));
    }
    case "check":
    case "repair": {
      const highest = number(query, "highest");
      if (op === "repair" && highest === undefined) return text(400, "give highest\n");
      const found = op === "repair" ? operator.repair(highest!, unhex(body), unhex(param(query, "again"))) : operator.check(highest);
      // `newer`: rows that the map would leave behind. Export and compare them first.
      const lines = [...found.lines.map((l) => l.text), ...found.newer, ...found.advice];
      if (found.accept.length) lines.push(`accept: ${hex(found.accept)}`);
      if (found.again.length) lines.push(found.waits, `again: ${hex(found.again)}`);
      return text(found.clean ? 200 : 409, [...lines, found.clean ? "clean" : "not clean", ""].join("\n"));
    }
    default: return text(404, "see src/index.ts for the routes\n");
  }
}

export default defineActor({
  fetch(req) {
    const [path, query = ""] = req.path.split("?");
    try {
      if (path.startsWith("/kv/") && path.length > 4) return keys(req, path.slice(4));
      if (path === "/kv") {
        const listed = users.list(param(query, "prefix") ?? "", undefined, 1000);
        return text(200, listed.map((k) => `${new TextDecoder().decode(k)}\n`).join(""));
      }
      if (path.startsWith("/admin/")) return administer(path.slice(7), query, req.text().trim());
      return text(404, "see src/index.ts for the routes\n");
    } catch (e) {
      if (!(e instanceof kv.KvError || e instanceof shard.ShardError)) throw e;
      // `closed`: the key's range was moving for the whole retry time; it was not written.
      return text(e.kind === "conflict" ? 409 : e.kind === "closed" ? 503 : 502, `${e.message}\n`);
    }
  },
});
