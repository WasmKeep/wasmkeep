/** The front's half of a room in the browser: `room.serve`. What it decides is pure and
 * shared with Rust (serve-vectors.txt). */
import { Client } from "./broadcast-client";
import type { Position } from "./room-types";
import { host, isChannel, isWebSocket, type ActorRequest, type ActorResponse } from "./request";

/** What the app says of a request to a room.
 * - `401`: nobody is signed in; `403`: not in this room. The page's client then stops;
 * - or the client's name: the user's, as `disconnect` takes it. It reads, and publishes only with
 *   `write`. */
export type Access = 401 | 403 | { name: string; write?: boolean };
export interface ServeOptions {
    /** Where the rooms are, `/rooms/` for `/rooms/<room>/join`, `history` and `publish`. */
    path: string;
    /** Who asks, and what they may do in `room`: **answer 403 for a room that your app does not
     * have,** as a room is made by the first who gets in. Read the session here; the page's
     * cookies come with every one of the three. */
    who(room: string, req: ActorRequest): Access;
    /** Other sites whose pages may use the rooms (`https://app.example`). The front's own may
     * always; without `Host` from your proxy, name it here. */
    origins?: string[];
    /** What is published for a text that the page sent: put the author in here, never trust one
     * that the page writes. `undefined` refuses it (422). As it came, if not given. */
    message?(text: string, name: string, room: string): string | undefined;
}
/** A request that is for a room. */
export interface Ask {
    room: string;
    op: "join" | "history" | "publish";
    after?: Position;
    limit: number;
    /** It opens a WebSocket or a channel. */
    opens: boolean;
}
const PAGE = 256, MOST = 9007199254740991n;
function decode(s: string): string | undefined {
    try {
        return decodeURIComponent(s);
    }
    catch {
        return undefined;
    }
}
function whole(s: string | undefined): bigint | undefined {
    const n = s !== undefined && /^[0-9]{1,16}$/.test(s) ? BigInt(s) : undefined;
    return n !== undefined && n <= MOST ? n : undefined;
}
/** `undefined`: not for a room. A number: the status that answers it. */
export function ask(at: string, method: string, target: string, opens: boolean): Ask | number | undefined {
    const [path, query = ""] = target.split(/\?(.*)/s);
    if (!path.startsWith(at))
        return undefined;
    const parts = path.slice(at.length).split("/"), op = parts[1];
    if (parts.length !== 2 || (op !== "join" && op !== "history" && op !== "publish"))
        return undefined;
    const room = decode(parts[0]);
    if (room === undefined || !/^[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}$/.test(room))
        return 404;
    if (method !== (op === "publish" ? "POST" : "GET"))
        return 405;
    const args = new Map(query.split("&").map(pair => pair.split(/=(.*)/s, 2) as [string, string | undefined]));
    const out: Ask = { room, op, limit: PAGE, opens };
    const [e, n] = op === "join" ? [args.get("e"), args.get("n")] : (args.get("after")?.split(/\.(.*)/s, 2) ?? []);
    if (e !== undefined || n !== undefined) {
        const after = { e: whole(e), n: whole(n) };
        if (after.e === undefined || after.n === undefined)
            return 400;
        out.after = after as Position;
    }
    if (args.has("limit")) {
        const limit = whole(args.get("limit"));
        if (limit === undefined)
            return 400;
        out.limit = limit < 1n ? 1 : limit > PAGE ? PAGE : Number(limit);
    }
    return out;
}
/** Whether a page of `origin` may ask: the front's own, or one that is allowed. No `Origin` is
 * no page of another site. */
export function same(origin: string | undefined, authority: string | undefined, allowed: string[]): boolean {
    if (origin === undefined || allowed.includes(origin))
        return true;
    const at = /^https?:\/\/(.+)$/i.exec(origin)?.[1];
    return at !== undefined && at.toLowerCase() === authority?.toLowerCase();
}
/** The message in a publish, or `undefined`. */
export function message(text: string): { id: string; body: string } | undefined {
    let m: any;
    try {
        m = JSON.parse(text);
    }
    catch {
        return undefined;
    }
    const fits = (s: unknown, most: number) => typeof s === "string" && s !== "" && new TextEncoder().encode(s).length <= most;
    return m && fits(m.id, 64) && fits(m.body, 65536) ? { id: m.id, body: m.body } : undefined;
}
const answer = (status: number, body = "", type = "text/plain; charset=utf-8"): ActorResponse =>
    ({ status, headers: { "content-type": type, "cache-control": "no-store", ...(status === 503 ? { "retry-after": "1" } : {}) }, body });
/** Answers a page's request to a room: the join, the history and the publish of
 * `@wasmkeep/sdk/browser`. `undefined` if the request is not for one: go on with yours.
 *
 * ```ts
 * const rooms = room.serve(req, { path: "/rooms/", who: (room, req) => {
 *   const user = session(req);                      // yours
 *   return user ? { name: user.id, write: true } : 401;
 * } });
 * if (rooms) return rooms;
 * ```
 *
 * The room `lobby` is `room/lobby`, with its map at `directory/bg:lobby`, as a release's
 * `big-room.wasm` has them by default. */
export function serve(req: ActorRequest, options: ServeOptions): ActorResponse | undefined {
    const asked = ask(options.path, req.method, req.path, isWebSocket(req) || isChannel(req));
    if (asked === undefined)
        return undefined;
    if (typeof asked === "number")
        return answer(asked);
    const origin = Object.entries(req.headers).find(([name]) => name.toLowerCase() === "origin")?.[1];
    if (!same(origin, host(req), options.origins ?? []))
        return answer(403, "another site\n");
    const who = options.who(asked.room, req);
    if (typeof who === "number")
        return answer(who);
    const client = new Client(`room/${asked.room}`);
    try {
        if (asked.op === "join")
            return asked.opens ? client.join(`directory/bg:${asked.room}`, who.name, asked.after) : answer(426, "a WebSocket\n");
        if (asked.op === "history")
            return { status: 200, headers: { "content-type": "application/json", "cache-control": "no-store" }, body: client.historyJSON(asked.after, asked.limit) };
        if (!who.write)
            return answer(403);
        // Every byte of a text can be six in JSON.
        const text = req.text(6 * 65536 + 1024);
        if (text === undefined)
            return answer(413);
        const sent = message(text);
        if (!sent)
            return answer(400, "an id of 1 to 64 bytes and a body of 1 to 65536\n");
        const body = options.message ? options.message(sent.body, who.name, asked.room) : sent.body;
        if (body === undefined)
            return answer(422);
        const [at] = client.publish([{ id: sent.id, body }]);
        return answer(200, `{"e":${at.e},"n":${at.n}}`, "application/json");
    }
    catch (e) {
        console.error(`room ${asked.room}: ${e instanceof Error ? e.message : e}`);
        return answer(503, "room unavailable, retry\n");
    }
}
