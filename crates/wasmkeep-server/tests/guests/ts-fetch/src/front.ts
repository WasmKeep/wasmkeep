// A front written with the TypeScript SDK, for the script that every SDK's front must
// answer alike: crates/wasmkeep-server/tests/front_langs.rs says what each route is
// asked, and holds the answers. Rust has the same routes (../../sdk-front).
import {
  CallError, acceptChannels, actors, caller, db, defineFront, directory, env, handOff, host, http, isChannel, isWebSocket, kv, queue, room, scheme, shard, unavailable, workflow,
  type ActorResponse, type CallResponse,
} from "@wasmkeep/sdk/front";

const param = (query: string, name: string) => query.split("&").map((p) => p.split("=")).find(([n]) => n === name)?.slice(1).join("=");

const said = (r: CallResponse | CallError) => (r instanceof CallError ? r.kind : `${r.status}:${r.text().trimEnd()}`);

function call(to: string, path: string): CallResponse | CallError {
  try {
    return actors.call(to, { path });
  } catch (e) {
    if (e instanceof CallError) return e;
    throw e;
  }
}

function fetched(url: string): string {
  try {
    const r = http.fetch(url, { timeoutMs: 0, limit: 0 });
    return `${r.status}:${r.text()} ${r.fields.get("x-twice")}`;
  } catch (e) {
    return (e as Error).message;
  }
}

function join(query: string): ActorResponse {
  const [e, n] = [param(query, "e"), param(query, "n")];
  const name = param(query, "room") ?? "r";
  const at = e !== undefined && n !== undefined ? { e: BigInt(e), n: BigInt(n) } : undefined;
  try {
    return new room.Client(`room/${name}`).join(param(query, "directory") ?? `directory/bg:${name}`, param(query, "c") ?? "", at);
  } catch (e) {
    return { status: 503, body: (e as Error).message };
  }
}

const failure = (f: () => unknown): string => {
  try {
    return `ran: ${f()}`;
  } catch (e) {
    return (e as Error).message;
  }
};
const text = (b: Uint8Array) => new TextDecoder().decode(b);

/** A key-value store: a version, what was put, a condition that does not hold, the keys. */
function stores(): string {
  const store = new kv.Client("kv", 2);
  const version = store.put("a", "one");
  const got = store.get("a");
  const stale = failure(() => store.compareAndSet("a", version + 7, "two"));
  return `${version} ${got ? text(got.value) : ""} | ${stale} | ${store.list("", undefined, 10).length}`;
}

/** A database that one actor keeps: values that arrive as they were, and one refused. */
function database(): string {
  const main = new db.Client("db/main", { migrations: ["CREATE TABLE front (n INTEGER UNIQUE, r REAL, b BLOB)"] });
  const add = "INSERT INTO front VALUES (?, ?, ?)";
  const n = main.exec(add, [9007199254740993n, 0.5, new TextEncoder().encode("ab")]);
  const again = failure(() => main.exec(add, [9007199254740993n, 0.5, null]));
  const { rows } = main.query("SELECT CAST(n AS TEXT), r * 2, length(b) FROM front");
  return `${n} ${rows[0].join(" ")} | ${again}`;
}

/** What a map's directory and its keeper say of a map that is not there. */
function noMap(): string {
  const d = failure(() => new directory.Client("directory/none").entries());
  return `${d} | ${failure(() => new shard.Admin("kv", "none").summary())}`;
}

function queues(): string {
  const inbox = new queue.Client("queue/inbox");
  const id = inbox.send("hello");
  const [message] = inbox.lease(10, 5000);
  return `${id} ${text(message.body)} ${inbox.ack(message)} ${inbox.ack(message)}`;
}

function workflows(): string {
  const orders = new workflow.Client("orders");
  const none = failure(() => orders.status("nobody"));
  const started = orders.start("o-1", "item=tea");
  return `${none} | ${!["running", "waiting"].includes(started.state)} | ${orders.cancel("o-1").state}`;
}

export default defineFront({
  fetch(req) {
    const [path, query = ""] = req.path.split("?");
    const { fields } = req;
    // Who asks for a room of a page: `?name=`.
    const page = room.serve(req, {
      path: "/rooms/",
      origins: ["https://app.example"],
      who(of) {
        const name = param(query, "name");
        if (name === "fails") throw new Error("sdk-test-secret");
        if (name === "nothing") return undefined as unknown as 401;
        if (name === undefined) return 401;
        return of === "new" && ["reader", "ann"].includes(name) ? { name, write: name === "ann" } : 403;
      },
      message: (text, name, of) => (text === "no" ? undefined : `${name}@${of}: ${text}`),
    });
    if (page) return page;
    if (path.startsWith("/ws/")) {
      const name = decodeURIComponent(path.slice("/ws/".length));
      if (!isWebSocket(req)) return { status: 404, body: "no websocket" };
      return handOff(param(query, "class") ?? "r", name, param(query, "to") ?? "/ws?from=front");
    }
    if (path.startsWith("/sub/")) {
      if (!isChannel(req)) return { status: 404, body: "no channel" };
      if (fields?.get("cookie") !== "session=1") return { status: 401, body: "who are you" };
      return handOff("r", path.slice("/sub/".length), "/ws?from=channel");
    }
    switch (path) {
      case "/who":
        return `${caller(req).kind} ${host(req)} ${scheme(req)}`;
      case "/self": {
        const a = actors.selfAddress();
        return `${a.tenant}/${a.class}/${a.name}`;
      }
      case "/random":
        return String(Math.random());
      case "/env":
        return ["GREETING", "NOT_SET"].map((name) => env.get(name) ?? "none").join(" ");
      case "/call":
        return said(call(decodeURIComponent(param(query, "to") ?? ""), param(query, "path") ?? "/"));
      case "/calls":
        return actors.callMany(["t/one", "nowhere/x", "_front/main", "t/two"].map((a) => [a, { path: "/opened" }])).map(said).join(" | ");
      case "/unavailable": {
        const r = call("nowhere/x", "/");
        return r instanceof CallError ? unavailable(r) : "ran";
      }
      case "/fetch":
        return fetched(param(query, "url") ?? "");
      case "/kv":
        return stores();
      case "/kv-map":
        return failure(() => kv.Client.onMap("kv", "nowhere").get("a"));
      case "/db":
        return database();
      case "/no-map":
        return noMap();
      case "/queue":
        return queues();
      case "/workflow":
        return workflows();
      case "/twice":
        return fields?.get("x-twice") ?? "none";
      case "/headers":
        return { headers: { "content-type": "a/b", "x-good": "1", "bad name": "2", "x-after": "3" }, body: "ok" };
      case "/echo":
        return { status: 201, headers: { "content-type": fields?.get("content-type") ?? "" }, body: req.bytes() };
      case "/fails":
        throw new Error("sdk-test-secret");
      // Without a look at what the request is: the node says no.
      case "/hand-off-anything":
        return handOff("r", "x", "/ws");
      case "/channels":
        return acceptChannels(req, ["/sub/*", "/rooms/*"], ["cookie"]);
      case "/disconnect":
        return failure(() => { const { closed, moved } = room.disconnect("new", param(query, "name") ?? ""); return `${closed},${moved}`; }).replace("ran: ", "");
      case "/join":
        return join(query);
      default:
        return { status: 404, body: "not found" };
    }
  },
});
