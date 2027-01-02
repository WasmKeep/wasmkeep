// Text and SQL values through a TypeScript actor, in the engine itself:
// what the SDK makes of text (the bytes of an answer, the text of a
// request, header values) and of SQL results. tests/ts_text.rs asks, on
// both engines, and holds every answer to the bytes it expects.
import { defineActor, json, sockets, storage } from "../../../../../sdks/typescript/src/index";

// Some apps and polyfills put a `btoa` of their own in place, which takes any
// text by making it UTF-8 first. What the SDK sends must not pass through it.
Object.assign(globalThis, { btoa: () => "b3RoZXI=", atob: () => "other" });

/** UTF-8 as the Encoding Standard writes it, one character at a time: what
 * `TextEncoder` must give, however the engine or the SDK gets there. */
function encodeByTheBook(s: string): number[] {
  const out: number[] = [];
  for (let i = 0; i < s.length; i++) {
    let c = s.charCodeAt(i);
    if (c >= 0xd800 && c <= 0xdfff) {
      const d = c <= 0xdbff && i + 1 < s.length ? s.charCodeAt(i + 1) : 0;
      if (d >= 0xdc00 && d <= 0xdfff) {
        c = 0x10000 + ((c - 0xd800) << 10) + (d - 0xdc00);
        i++;
      } else {
        c = 0xfffd;
      }
    }
    if (c < 0x80) out.push(c);
    else if (c < 0x800) out.push(0xc0 | (c >> 6), 0x80 | (c & 0x3f));
    else if (c < 0x10000) out.push(0xe0 | (c >> 12), 0x80 | ((c >> 6) & 0x3f), 0x80 | (c & 0x3f));
    else out.push(0xf0 | (c >> 18), 0x80 | ((c >> 12) & 0x3f), 0x80 | ((c >> 6) & 0x3f), 0x80 | (c & 0x3f));
  }
  return out;
}

/** The decoder of the Encoding Standard: `undefined` where a fatal one throws. */
function decodeByTheBook(b: Uint8Array, fatal: boolean): string | undefined {
  let s = "";
  let i = b[0] === 0xef && b[1] === 0xbb && b[2] === 0xbf ? 3 : 0;
  while (i < b.length) {
    const x = b[i];
    let cp = x, need = 0, lower = 0x80, upper = 0xbf;
    if (x < 0x80) {
      i++;
    } else {
      if (x >= 0xc2 && x <= 0xdf) { need = 1; cp = x & 0x1f; }
      else if (x >= 0xe0 && x <= 0xef) { need = 2; cp = x & 0x0f; if (x === 0xe0) lower = 0xa0; if (x === 0xed) upper = 0x9f; }
      else if (x >= 0xf0 && x <= 0xf4) { need = 3; cp = x & 0x07; if (x === 0xf0) lower = 0x90; if (x === 0xf4) upper = 0x8f; }
      let j = 1;
      for (; need > 0 && j <= need; j++) {
        const y = b[i + j];
        if (y === undefined || y < lower || y > upper) break;
        lower = 0x80; upper = 0xbf;
        cp = (cp << 6) | (y & 0x3f);
      }
      if (need === 0 || j <= need) {
        if (fatal) return undefined;
        cp = 0xfffd;
        i += need === 0 ? 1 : j;
      } else {
        i += need + 1;
      }
    }
    s += String.fromCodePoint(cp);
  }
  return s;
}

function random(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const RANGES = [[0, 0x80], [0x80, 0x100], [0x100, 0x800], [0x800, 0xd800], [0xd800, 0xe000], [0xe000, 0x10000]];
const FIXED = ["", "x", "\x7f\x80\xff", "caf\xe9", "%41 %u0041 100% +", "a\0b", "\ufeffbom", "\ud83d\ude00", "a\ud800b", "\udc00", "\ud83d", "\udc00\ud800", "\u07ff\u0800\uffff\u{10000}\u{10ffff}"];
const BAD = [[0xff], [0xc3, 0x28], [0xe2, 0x82], [0xed, 0xa0, 0x80], [0xc0, 0xaf], [0xf4, 0x90, 0x80, 0x80], [0xf0, 0x9f, 0x98], [0xef, 0xbb, 0xbf, 0xef, 0xbb, 0xbf, 0x41]];

/** What differs from the book for the seeds `from` to `to`, at most five. */
function differences(from: number, to: number): string[] {
  const wrong: string[] = [];
  const encoder = new TextEncoder();
  const check = (s: string, bytes: Uint8Array, what: string) => {
    const got = encoder.encode(s);
    const want = encodeByTheBook(s);
    if (!(got instanceof Uint8Array) || got.length !== want.length || want.some((v, i) => got[i] !== v)) wrong.push(`encode ${what}`);
    for (const b of [bytes, Uint8Array.from(want)]) {
      for (const fatal of [false, true]) {
        let text: string | undefined;
        try {
          text = new TextDecoder("utf-8", { fatal }).decode(b);
        } catch (e) {
          if (!(e instanceof TypeError)) wrong.push(`decode ${what}: threw ${String(e)}`);
        }
        if (text !== decodeByTheBook(b, fatal)) wrong.push(`decode ${what} fatal=${fatal}`);
      }
    }
  };
  for (let seed = from; seed < to && wrong.length < 5; seed++) {
    const next = random(seed);
    // Short ones, and long ones: the SDK treats them differently.
    const length = Math.floor(next() * (seed % 4 === 0 ? 400 : 30));
    const only = seed % 5 === 0 ? 1 + Math.floor(next() * 2) : RANGES.length;
    let s = "";
    for (let i = 0; i < length; i++) {
      const [lo, hi] = RANGES[Math.floor(next() * only)];
      s += String.fromCharCode(lo + Math.floor(next() * (hi - lo)));
    }
    const bytes = new Uint8Array(length);
    for (let i = 0; i < length; i++) bytes[i] = next() < 0.6 ? Math.floor(next() * 0x80) : 0x80 + Math.floor(next() * 0x80);
    check(s, bytes, `seed ${seed}`);
  }
  if (from === 0) {
    const pad = "\xe9".repeat(100);
    for (const s of FIXED) for (const t of [s, "x".repeat(100) + s, s + pad]) check(t, new Uint8Array(), JSON.stringify(t));
    for (const b of BAD) {
      const padded = encodeByTheBook(pad);
      for (const bytes of [b, [...padded, ...b], [...b, ...padded]]) check("", Uint8Array.from(bytes), `bytes ${bytes.length}`);
    }
  }
  return wrong;
}

const show = (v: unknown): unknown =>
  typeof v === "bigint" ? `${v}n` : v instanceof Uint8Array ? `blob:${Array.from(v).join(".")}` : v;
const shown = (rows: Record<string, unknown>[]) => rows.map((row) => Object.keys(row).map((k) => [k, show(row[k])]));

/** The requests of before, by their path, without keeping them. */
const earlier: [string, WeakRef<object>][] = [];

export default defineActor({
  fetch(req) {
    if (req.path === "/held") return json(earlier.splice(0).flatMap(([path, r]) => (r.deref() === undefined ? [] : [path])));
    earlier.push([req.path, new WeakRef(req)]);
    const [path, query = ""] = req.path.split("?");
    switch (path) {
      case "/self": {
        const [from, to] = query.split("-").map(Number);
        return json(differences(from, to));
      }
      case "/echo":
        return req.text();
      case "/echo-json":
        return json(req.json());
      case "/bytes":
        return req.bytes();
      case "/surrogates":
        // Lone ones, short and past the length at which the SDK changes its way.
        return query === "long" ? "a\ud800b\udc00" + "\xe9x".repeat(200) + "\ud83d" : "a\ud800b\udc00\ud83d";
      case "/large": {
        const [unit, count] = query.split(",");
        return decodeURIComponent(unit).repeat(Number(count));
      }
      case "/nothing":
        return query === "bytes" ? new Uint8Array() : query === "status" ? { status: 204 } : "";
      case "/headers":
        return {
          status: 201,
          headers: { "X-Plain": "a", "content-type": "text/x-test", "x-text": "caf\xe9 \u6f22" },
          headerList: [["Set-Cookie", "a=1"], ["set-cookie", "b=2"]],
          body: JSON.stringify({ list: req.headerList, first: req.headers, all: req.fields!.getAll("X-Many") }),
        };
      case "/half-an-emoji":
        // What cutting "a\u{1f600}" after two units leaves: bound, in the statement itself, and sent.
        return json({
          rows: shown(storage.query("SELECT ?1 AS bound, 'a\ud83d' AS written, length(?1) AS n", "a\ud83d")),
          sent: [sockets.send(999999n, "a\ud83d"), sockets.trySend(999999n, "a\ud83d")],
        });
      case "/sql": {
        storage.exec("CREATE TABLE IF NOT EXISTS t (a, b)");
        storage.exec("DELETE FROM t");
        const changed = storage.exec("INSERT INTO t VALUES (?1, ?2), (?3, ?4)", 2 ** 53 - 1, 2n ** 53n, new Uint8Array([0, 255]), null);
        return json({
          changed,
          edges: shown(
            storage.query(
              "SELECT 9007199254740991 AS a, 9007199254740992 AS b, -9007199254740991 AS c, -9007199254740992 AS d, " +
                "9223372036854775807 AS e, -9223372036854775808 AS f, 0 AS g, 1.5 AS h, 2.0 AS i",
            ),
          ),
          kinds: shown(storage.query("SELECT NULL AS n, 'h\u00e9 \u6f22 \ud83d\ude00' AS t, '' AS e, x'00ff10' AS b, x'' AS z")),
          proto: shown(storage.query('SELECT 1 AS a, 2 AS "__proto__", 3 AS b, 4 AS a')),
          own: storage.query('SELECT 2 AS "__proto__"').map((row) => [Object.getPrototypeOf(row) === Object.prototype, Object.hasOwn(row, "__proto__")]),
          none: storage.query("SELECT 1 AS a WHERE 0"),
          stored: shown(storage.query("SELECT a, b, typeof(a) AS ta, typeof(b) AS tb FROM t ORDER BY rowid")),
          bound: shown(storage.query("SELECT typeof(?1) AS a, typeof(?2) AS b, typeof(?3) AS c, ?4 AS d", 2 ** 53, true, "x", "\ud83d\ude00")),
        });
      }
    }
    return { status: 404, body: "not found\n" };
  },
});
