// An actor that stores and lists files with the TypeScript SDK
// (`@wasmkeep/sdk/blobs`, ADR 0030): the routes of the Rust one in
// ../files-rust that every SDK has (crates/wasmkeep-server/tests/cluster/blobs.rs
// runs both).

import { defineActor, type ActorRequest } from "@wasmkeep/sdk";
import * as blobs from "@wasmkeep/sdk/blobs";

const STATUS: Record<string, number> = {
  "invalid-key": 400,
  "not-allowed": 403,
  conflict: 409,
  "too-large": 413,
  "quota-exceeded": 507,
};

function query(path: string, name: string): string | undefined {
  const q = path.split("?")[1] ?? "";
  for (const pair of q.split("&")) {
    const at = pair.indexOf("=");
    if (at > 0 && pair.slice(0, at) === name) return pair.slice(at + 1);
  }
  return undefined;
}

function answer(f: () => string) {
  try {
    return f();
  } catch (e) {
    if (e instanceof NotFound) return { status: 404, body: "none" };
    if (e instanceof blobs.BlobError) {
      return { status: STATUS[e.kind] ?? 503, body: `err:${e.message}` };
    }
    throw e;
  }
}

export default defineActor({
  fetch(req) {
    const path = req.path.split("?")[0];
    if (path.startsWith("/files/")) {
      const key = path.slice("/files/".length);
      if (req.method === "PUT") {
        return answer(() => {
          const i = blobs.put(key, req.bytes(), {
            contentType: query(req.path, "type"),
            ifAbsent: req.headers["if-none-match"] === "*",
            ifMatch: req.headers["if-match"],
          });
          return `ok ${i.etag} ${i.size} ${i.contentType}`;
        });
      }
      if (req.method === "DELETE") {
        return answer(() => {
          blobs.delete(key);
          return "ok";
        });
      }
      return answer(() => {
        const f = blobs.get(key);
        if (f === undefined) throw new NotFound();
        if (!(f.body instanceof Uint8Array)) throw new TypeError("a body of another realm");
        return f.text();
      });
    }
    if (path.startsWith("/info/")) {
      return answer(() => {
        const i = blobs.head(path.slice("/info/".length));
        if (i === undefined) throw new NotFound();
        return `${i.size} ${i.contentType}`;
      });
    }
    if (path === "/all") {
      const page = Number(query(req.path, "page") ?? "1000");
      return answer(() => [...blobs.listAll(query(req.path, "prefix") ?? "", page)].map((i) => i.key).join("\n"));
    }
    if (path === "/page") {
      return answer(() => {
        const l = blobs.list({
          prefix: query(req.path, "prefix"),
          after: query(req.path, "after"),
          limit: Number(query(req.path, "limit") ?? "1000"),
        });
        return [...l.entries.map((e) => e.key), `next=${l.next ?? "-"}`].join("\n");
      });
    }
    if (path.startsWith("/link/")) {
      return answer(() =>
        blobs.linkDownload(path.slice("/link/".length), { inline: req.path.endsWith("?inline") }),
      );
    }
    if (path.startsWith("/upload-link/")) {
      return answer(() => blobs.linkUpload(path.slice("/upload-link/".length), { size: 10, contentType: "image/png" }).url);
    }
    return parts(req, path) ?? { status: 404, body: "no route" };
  },
});

/** What an event left open, for a later one. */
let reader: blobs.Reader | undefined;
let writer: blobs.Writer | undefined;

/** Reads `r` to its end in parts of `part`: how much, and whether each part of
 * it is the pattern's from `at`. */
function readParts(r: blobs.Reader, part: number, at: number): [number, string] {
  let read = 0;
  let good = "good";
  for (let p = r.read(part); p !== undefined; p = r.read(part)) {
    if (!(p instanceof Uint8Array) || p[0] !== at % 251 || p[p.length - 1] !== (at + p.length - 1) % 251) good = "bad";
    read += p.length;
    at += p.length;
  }
  return [read, good];
}

function openRead(key: string, options?: blobs.ReadOptions): blobs.Reader {
  const r = blobs.openRead(key, options);
  if (r === undefined) throw new NotFound();
  return r;
}

/** The streams' routes; `undefined` for another. */
function parts(req: ActorRequest, path: string) {
  const number = (name: string) => (query(req.path, name) === undefined ? undefined : Number(query(req.path, name)));
  const [, route, ...rest] = path.split("/");
  const key = rest.join("/");
  const then = query(req.path, "then");
  const part = number("part") ?? 65_536;
  if (route === "left") {
    return answer(() => {
      if (key === "read") return `read ${readParts(reader!, part, part)[0]}`;
      writer!.write("more");
      return `ok ${writer!.finish().size}`;
    });
  }
  if (route === "many") {
    return answer(() => {
      const open: blobs.Reader[] = [];
      for (;;) {
        try {
          open.push(openRead(key));
        } catch (e) {
          if (!(e instanceof blobs.BlobError)) throw e;
          for (const r of open) r.close();
          openRead(key).close();
          return `${open.length} err:${e.message} 1`;
        }
      }
    });
  }
  if (route !== "parts") return undefined;
  if (req.method === "POST") {
    return answer(() => {
      const w = blobs.openWrite(key, { ifAbsent: req.headers["if-none-match"] === "*" });
      // Doubled, not made byte by byte: within the event's CPU budget.
      const pattern = new Uint8Array(part + 251);
      for (let i = 0; i < 251; i++) pattern[i] = i;
      for (let made = 251; made < pattern.length; made *= 2) pattern.copyWithin(made, 0, made);
      const n = number("n") ?? 0;
      for (let at = 0; at < n; at += part) w.write(pattern.subarray(at % 251, (at % 251) + Math.min(part, n - at)));
      if (then === "leave") writer = w;
      if (then === "abandon") w.abandon();
      return then === "leave" ? "left" : then === "abandon" ? "abandoned" : `ok ${w.finish().size}`;
    });
  }
  return answer(() => {
    const r = openRead(key, { start: number("start"), length: number("len") });
    if (then === "leave") {
      r.read(part);
      reader = r;
      return "left";
    }
    return `${r.info.size} ${readParts(r, part, number("start") ?? 0).join(" ")}`;
  });
}

/** A missing file: answered 404 `none`. */
class NotFound extends Error {}
