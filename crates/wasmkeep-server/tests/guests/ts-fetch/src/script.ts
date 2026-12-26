// The behaviour script's routes (/sdk/...): what every SDK must answer
// alike. crates/wasmkeep-server/tests/languages.rs holds the answers; the
// guests of the other languages have the same routes.
import { CallError, SqlError, actors, alarms, caller, env, host, http, kv, scheme, sockets, storage, unavailable, type ActorRequest, type ActorResponse } from "@wasmkeep/sdk";

/** Bytes the SDK handed out: the app's own `Uint8Array` on every engine. */
export function bytes(v: unknown): Uint8Array {
  if (!(v instanceof Uint8Array)) throw new TypeError("not a Uint8Array of this realm");
  return v;
}

/** Sends to a client that does not read, until a send fails: /sdk/why says
 * why it did. */
export function fill(conn: bigint): void {
  const frame = new Uint8Array(65536);
  for (let i = 0; i < 4096; i++) {
    const sent = sockets.trySend(conn, frame);
    if (sent !== "ok") {
      storage.exec("INSERT OR REPLACE INTO t VALUES ('why', ?)", sent);
      return;
    }
  }
}

function kind(f: () => unknown): string {
  try {
    f();
    return "ran";
  } catch (e) {
    return (e as SqlError).kind;
  }
}

/** `ran`, or the error as `kind: message`. */
function said(f: () => unknown): string {
  try {
    f();
    return "ran";
  } catch (e) {
    return `${(e as SqlError).kind}: ${(e as SqlError).message}`;
  }
}

const keep = () => storage.exec("INSERT INTO t VALUES (hex(randomblob(8)), 'kept')");

/** A flush after a write, one inside a transaction, then a write that no
 * flush covers. */
function flush(): string {
  keep();
  const flushed = said(() => storage.flush());
  storage.exec("BEGIN");
  const inside = said(() => storage.flush());
  storage.exec("ROLLBACK");
  keep();
  return `${flushed} | ${inside}`;
}

/** A durable delete inside a transaction, one outside, then a statement. */
function deleteDurable(): string {
  storage.exec("BEGIN");
  const inside = said(() => storage.deleteSelfDurable());
  storage.exec("ROLLBACK");
  const deleted = said(() => storage.deleteSelfDurable());
  return `${inside} | ${deleted} | ${said(() => storage.query("SELECT 1"))}`;
}

const count = (sql: string) => Number(storage.query(sql)[0].n);

function values(): string {
  const said = "déjà vu, plus long que vingt-trois octets";
  const rows = storage.query(
    "SELECT ? AS a, ? AS b, ? AS c, ? AS d, ? AS e",
    null,
    -9007199254740993n,
    1.5,
    said,
    new Uint8Array([0, 255, 7]),
  );
  const r = rows[0];
  const blob = bytes(r.e);
  return `${rows.length} ${Object.keys(r).length} ${r.a === null} ${r.b} ${r.c} ${r.d} ${blob.length}:${blob[1]}`;
}

function tx(): string {
  const sql = "SELECT count(*) AS n FROM t WHERE k = 'tx'";
  storage.exec("BEGIN");
  storage.exec("INSERT INTO t VALUES ('tx', 1)");
  storage.exec("ROLLBACK");
  const rolledBack = count(sql);
  storage.exec("BEGIN");
  storage.exec("INSERT INTO t VALUES ('tx', 1)");
  const inside = kind(() => storage.execDurable("INSERT INTO t VALUES ('tx2', 1)"));
  storage.execDurable("COMMIT");
  return `${rolledBack} ${inside} ${count(sql)}`;
}

function many(): string {
  const kilobyte = new Uint8Array(1000);
  let sum = 0;
  for (let i = 0; i < 2000; i++) sum += Number(storage.query("SELECT length(?) AS n", kilobyte)[0].n);
  return String(sum);
}

function ttl(): string {
  const store = new kv.Client("kv", 1);
  store.putWith("at-once", "v", { ttlMs: 0 });
  store.put("kept", "v");
  return [store.get("at-once"), store.get("kept")].map((e) => (e ? new TextDecoder().decode(bytes(e.value)) : "none")).join(" ");
}

function texts(): string {
  const store = new kv.Client("kv", 1);
  store.put("taken", "v");
  const failing = [
    () => store.compareAndSet("taken", undefined, "w"),
    () => store.get("k".repeat(1025)),
    () => new kv.Client("nowhere", 1).get("k"),
  ];
  return failing
    .map((f) => {
      try {
        f();
        return "ran";
      } catch (e) {
        return (e as Error).message;
      }
    })
    .join(" | ");
}

/** The header x-twice of this request, of an actor's answer and of a
 * server's: each has it twice. */
function first(req: ActorRequest, url: string): string {
  const called = actors.call("counter/other", { path: "/sdk/twice" });
  bytes(called.body);
  return [req, called, http.fetch(url)].map((h) => h.headers["x-twice"]).join(" ");
}

function zero(url: string): string {
  try {
    const got = http.fetch(url, { timeoutMs: 0, limit: 0 });
    return `${got.status}:${got.text()}`;
  } catch (e) {
    return `error: ${(e as Error).message}`;
  }
}

/** Answers `route` (the path after /sdk/); `url` is the query's. */
export function script(req: ActorRequest, route: string, url: string): ActorResponse {
  switch (route) {
    case "values":
      return values();
    case "syntax":
      return kind(() => storage.exec("NOT SQL"));
    case "durable": {
      const n = storage.execDurable("INSERT INTO t VALUES ('durable', ?)", 1);
      return `${n} ${kind(() => storage.execDurable("BEGIN")) === "ran" ? "began" : "refused"}`;
    }
    case "tx":
      return tx();
    case "keep":
      keep();
      return String(count("SELECT count(*) AS n FROM t WHERE v = 'kept'"));
    case "delete":
      storage.deleteSelf();
      return "deleted";
    case "flush":
      return flush();
    case "delete-durable":
      return deleteDurable();
    case "who": {
      const a = actors.selfAddress();
      return `${a.tenant}/${a.class}/${a.name}`;
    }
    // What the language draws from, one a word: another instance draws others.
    case "random":
      return `${Math.random()} ${crypto.getRandomValues(new Uint32Array(2)).join("-")} ${crypto.randomUUID()}`;
    case "env":
      return env.get("NOT_SET") ?? "none";
    case "many":
      return many();
    case "alarm":
      alarms.set(Date.now() + 50);
      return String(alarms.get() !== undefined);
    case "fired":
      return String(count("SELECT count(*) AS n FROM t WHERE k = 'fired'"));
    case "fails":
      storage.exec("INSERT INTO t VALUES ('sdk-test-secret', 1), ('sdk-test-secret', 2)");
      return "ran";
    case "many-calls": {
      const calls = ["counter/other", "nowhere/x", "counter/a"].map((a) => [a, { path: "/sdk/twice" }] as const);
      return actors.callMany(calls).map((r) => (r instanceof CallError ? r.kind : r.status)).join(" ");
    }
    case "ttl":
      return ttl();
    case "texts":
      return texts();
    case "gone":
      return sockets.trySend(999999n, "x");
    case "why":
      return String(storage.query("SELECT v FROM t WHERE k = 'why'")[0]?.v ?? "nothing");
    case "caller": {
      const who = caller(req);
      const from = who.kind === "actor" ? `actor ${who.address.tenant}/${who.address.class}/${who.address.name}` : who.kind;
      return `${from} ${host(req)} ${scheme(req)}`;
    }
    // What another actor reads of this one, which gives itself out as the front.
    case "called":
      return actors.call("counter/other", { path: "/sdk/caller", headers: { "x-wasmkeep-caller": "default/_front/main" } }).text();
    case "unavailable":
      try {
        return actors.call("nowhere/x").text();
      } catch (e) {
        return unavailable(e);
      }
    case "zero":
      return zero(url);
    case "first":
      return first(req, url);
    case "twice":
      return { headerList: [["x-twice", "one"], ["x-twice", "two"]], body: "ok" };
    case "type":
      return { headers: { "content-type": "a/b" }, body: "ok" };
    case "bad-header":
      return { headers: { "x-good": "1", "bad name": "2", "x-bad": "a\nb", "x-after": "3" }, body: "ok" };
    case "echo":
      return { status: 201, headers: { "content-type": req.headers["content-type"], "x-method": req.method }, body: req.bytes() };
  }
  return { status: 404, body: "no such route\n" };
}
