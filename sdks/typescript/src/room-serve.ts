/** The front's half of a room in the browser: `room.serve`. What it decides is pure and
 * shared with Rust (serve-vectors.txt). */
import { Client, type Disconnected } from "./broadcast-client";
import type { Position } from "./room-types";
import { textFault } from "./problem";
import { host, scheme, type ActorRequest, type ActorResponse } from "./request";

/** What the app says of a request to a room.
 * - `401`: nobody is signed in; `403`: not in this room. The page's client then stops;
 * - or the client's name: the user's, as `disconnect` takes it. It reads, and publishes only with
 *   `write: true`.
 *
 * Anything else is a fault of the app: it is logged, the page gets 500, and the room is not asked. */
export type Access = 401 | 403 | { name: string; write?: boolean };
export interface ServeOptions {
    /** Where the rooms are, `/rooms/` for `/rooms/<room>/join`, `history` and `publish`. */
    path: string;
    /** Who asks, and what they may do in `room`: **answer 403 for a room that your app does not
     * have,** as a room is made by the first who gets in. The page's cookies come with every one
     * of the three. Not `async`, as a front is not: `actors.call` answers at once. */
    who(room: string, req: ActorRequest): Access;
    /** Other sites whose pages may use the rooms (`https://app.example`), with their user's
     * cookies: their browsers are told so (CORS). **Such a page then acts as that user in every
     * room that `who` allows.** Never `null`, which any page can be. The front's own may always; without `Host` from
     * your proxy, name it here. */
    origins?: string[];
    /** What is published for a text that the page sent: put the author in here, never trust one
     * that the page writes. `undefined` refuses it (422). As it came, if not given. */
    message?(text: string, name: string, room: string): string | undefined;
}
/** What the handler looks at in a request. */
export interface Facts {
    method: string;
    /** Path and query. */
    target: string;
    /** What the host says that it opens (`x-wasmkeep-upgrade`). */
    upgrade?: string;
    origin?: string;
    host?: string;
    /** The front's own scheme is https, as the proxy says. */
    https: boolean;
    /** The `Content-Type`. */
    content?: string;
}
/** What a room is asked. */
export interface Ask {
    room: string;
    op: "join" | "history" | "publish";
    name: string;
    after?: Position;
    limit: number;
}
export type Decision = (
    /** Not for a room. */
    | { do: "else" }
    /** `fault`: what is wrong with what the app said. */
    | { do: "status"; status: number; why?: string; fault?: string }
    /** The browser's question before the page's request, which has this method. */
    | { do: "preflight"; method: string }
    | { do: "ask"; ask: Ask }) & {
    /** A page of another, allowed site reads the answer. */
    shared?: boolean;
};
const PAGE = 256, TEXT = 65536, MOST = 9007199254740991n;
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
/** The first `name` in the query, as it stands: nothing in it is decoded. Without a `=` it is
 * there, and empty. */
function arg(target: string, name: string): string | undefined {
    const at = target.indexOf("?");
    for (const pair of at < 0 ? [] : target.slice(at + 1).split("&")) {
        const is = pair.indexOf("=");
        if ((is < 0 ? pair : pair.slice(0, is)) === name)
            return is < 0 ? "" : pair.slice(is + 1);
    }
    return undefined;
}
/** The position and the rows that the query asks for, or `undefined`. */
function page(op: Ask["op"], target: string): { after?: Position; limit: number } | undefined {
    let e: string | undefined, n: string | undefined;
    if (op === "join")
        [e, n] = [arg(target, "e"), arg(target, "n")];
    else {
        const after = arg(target, "after"), dot = after?.indexOf(".") ?? -1;
        [e, n] = dot < 0 ? [after, undefined] : [after!.slice(0, dot), after!.slice(dot + 1)];
    }
    const asked = arg(target, "limit"), limit = asked === undefined ? BigInt(PAGE) : whole(asked);
    if (limit === undefined)
        return undefined;
    const rows = limit < 1n ? 1 : limit > BigInt(PAGE) ? PAGE : Number(limit);
    if (e === undefined && n === undefined)
        return { limit: rows };
    // A browser client before 0.26 could come to hold `n = -1`, after a reset in a room with no
    // message. It is before every position: the join has none, and the history is asked from
    // 0.0, which the room answers with a reset that puts the page right.
    if (n === "-1" && whole(e) !== undefined)
        return op === "join" ? { limit: rows } : { after: { e: 0n, n: 0n } as Position, limit: rows };
    const after = { e: whole(e), n: whole(n) };
    return after.e === undefined || after.n === undefined ? undefined : { after: after as Position, limit: rows };
}
/** ASCII alone: `toLowerCase` makes a `k` of the Kelvin sign. */
const lower = (s: string) => s.replace(/[A-Z]/g, c => c.toLowerCase());
/** Whether `origin` is the front's own site. A page that came over http is not, where the front
 * is behind https: anybody on the way can write it. */
function own(origin: string, facts: Facts): boolean {
    const [, s, at] = /^http(s?):\/\/(.+)$/s.exec(lower(origin)) ?? [];
    return at !== undefined && facts.host !== undefined && (s === "s" || !facts.https) && at === lower(facts.host);
}
const isJson = (content?: string) => content !== undefined && /^[ \t]*application\/json[ \t]*$/.test(lower(content.split(";")[0]));
/** What is wrong with what the app's `who` gave, or `undefined`. */
function fault(who: unknown): string | undefined {
    if (typeof (who as Promise<unknown> | undefined)?.then === "function")
        return "`who` gave a Promise: a front waits for none, so answer at once and without `async`";
    const { name } = (who ?? {}) as { name?: unknown };
    return typeof name === "string" && name !== "" ? undefined : "`who` gave none of 401, 403 and { name }";
}
/** All that the handler decides, and in this order: whose request it is, the room's name (404),
 * the method (405, or the answer to a preflight), the query (400), the page's site (403), who
 * asks (401, 403, or 500 where the app says nothing usable), and what they may do (426, 403,
 * 415). `who` is asked once at most, and never for a page of a site that is not allowed. */
export function decide(at: string, allowed: readonly string[], facts: Facts, who: (room: string) => unknown): Decision {
    const path = facts.target.split("?")[0];
    if (!path.startsWith(at))
        return { do: "else" };
    const [asked, op, ...rest] = path.slice(at.length).split("/");
    if (rest.length || (op !== "join" && op !== "history" && op !== "publish"))
        return { do: "else" };
    const listed = facts.origin !== undefined && allowed.includes(facts.origin);
    // A WebSocket is not subject to CORS.
    const shared = listed && op !== "join", method = op === "publish" ? "POST" : "GET";
    const status = (status: number, why?: string, fault?: string): Decision => ({ do: "status", status, why, fault, shared });
    const room = decode(asked);
    if (room === undefined || !/^[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}$/.test(room))
        return status(404);
    if (facts.method !== method)
        return facts.method === "OPTIONS" && shared ? { do: "preflight", method, shared } : status(405);
    const query = page(op, facts.target);
    if (!query)
        return status(400);
    if (!listed && facts.origin !== undefined && !own(facts.origin, facts))
        return status(403, "another site\n");
    const access = who(room);
    if (access === 401 || access === 403)
        return status(access);
    const wrong = fault(access);
    if (wrong)
        return status(500, undefined, wrong);
    const { name, write } = access as { name: string; write?: unknown };
    if (op === "join" && facts.upgrade !== "websocket" && facts.upgrade !== "channel")
        return status(426, "a WebSocket\n");
    if (op === "publish" && write !== true)
        return status(403);
    // A form of another site cannot send this without the browser's question.
    if (op === "publish" && !isJson(facts.content))
        return status(415, "content-type: application/json\n");
    return { do: "ask", ask: { room, op, name, ...query }, shared };
}
/** The message in a publish, or `undefined`. */
export function message(sent: Uint8Array): { id: string; body: string } | undefined {
    let m: any;
    try {
        const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(sent);
        m = JSON.parse(text);
        // As strict as the other SDKs: no key twice, no half character, not too deep.
        if (textFault(text) !== undefined)
            return undefined;
    }
    catch {
        return undefined;
    }
    const fits = (s: unknown, most: number) => typeof s === "string" && s !== "" && size(s) <= most;
    return m && fits(m.id, 64) && fits(m.body, TEXT) ? { id: m.id, body: m.body } : undefined;
}
/** The bytes of `s` in UTF-8, counted by the engine itself: 64 KiB take the encoder 10 ms on
 * QuickJS, and a front has 50 for all of its request. */
function size(s: string): number {
    // Also what is too long whatever it is.
    if (!/[^\x00-\x7f]/.test(s) || s.length > TEXT)
        return s.length;
    try {
        return unescape(encodeURIComponent(s)).length;
    }
    catch {
        return new TextEncoder().encode(s).length;
    }
}
type Full = { status: number; headers: Record<string, string>; body: string };
const answer = (status: number, body = "", type = "text/plain; charset=utf-8"): Full =>
    ({ status, headers: { "content-type": type, "cache-control": "no-store", "x-content-type-options": "nosniff", ...(status === 503 ? { "retry-after": "1" } : {}) }, body });
/** Answers a page's request to a room: the join, the history and the publish of
 * `@wasmkeep/sdk/browser`. `undefined` if the request is not for one: go on with yours.
 *
 * ```ts
 * const user = session(req);                        // yours
 * const rooms = room.serve(req, {
 *   path: "/rooms/",
 *   who: room => !user ? 401 : room === "lobby" ? { name: user.id, write: true } : 403,
 *   // The author is who you say, not who the page says.
 *   message: (text, name) => JSON.stringify({ by: name, text }),
 * });
 * if (rooms) return rooms;
 * ```
 *
 * The room `lobby` is `room/lobby`, with its map at `directory/bg:lobby`, as a release's
 * `big-room.wasm` has them by default. */
export function serve(req: ActorRequest, options: ServeOptions): ActorResponse | undefined {
    const first = (name: string) => req.fields ? req.fields.get(name) : Object.entries(req.headers).find(([n]) => n.toLowerCase() === name)?.[1];
    const origin = first("origin"), origins: unknown = options.origins === undefined ? [] : options.origins;
    // From a front without types: `includes` of a text finds a part of it, and lets that site in.
    if (!Array.isArray(origins))
        throw TypeError("`origins` is an array of sites");
    const decided = decide(options.path, origins, {
        method: req.method, target: req.path, upgrade: first("x-wasmkeep-upgrade") ?? undefined, origin: origin ?? undefined,
        host: host(req), https: scheme(req) === "https", content: first("content-type") ?? undefined,
    }, room => options.who(room, req));
    if (decided.do === "else")
        return undefined;
    let said: ActorResponse;
    if (decided.do === "status") {
        if (decided.fault)
            console.error(`${req.path.split("?")[0]}: ${decided.fault}`);
        said = answer(decided.status, decided.why);
    }
    else if (decided.do === "preflight") {
        const allows = answer(204);
        Object.assign(allows.headers, { "access-control-allow-methods": decided.method, "access-control-allow-headers": "content-type", "access-control-max-age": "600" });
        said = allows;
    }
    else {
        try {
            said = run(decided.ask, req, options);
        }
        catch (e) {
            const why = e instanceof Error ? e.message : String(e);
            console.error(`room ${decided.ask.room}: ${why}`);
            // A room that was not reached is asked again; one that refuses says the same each time.
            said = why === "room answered 400" ? answer(400, "the room refuses this\n") : answer(503, "room unavailable, retry\n");
        }
    }
    if (origins.length)
        Object.assign((said as Full).headers, { vary: "origin" });
    // Never `*`: the request came with the user's cookies.
    if (decided.shared)
        Object.assign((said as Full).headers, { "access-control-allow-origin": origin, "access-control-allow-credentials": "true",
            "access-control-expose-headers": "retry-after" });
    return said;
}
function run({ room, op, name, after, limit }: Ask, req: ActorRequest, options: ServeOptions): ActorResponse {
    const client = new Client(`room/${room}`);
    if (op === "join")
        return client.join(`directory/bg:${room}`, name, after);
    if (op === "history")
        return { ...answer(200, "", "application/json"), body: client.historyJSON(after, limit) };
    // Every byte of a text can be six in JSON.
    let bytes: Uint8Array | undefined;
    try {
        bytes = req.bytes(6 * TEXT + 1024);
    }
    catch {
        return answer(400, "the body broke off\n");
    }
    if (bytes === undefined)
        return answer(413);
    const sent = message(bytes);
    if (!sent)
        return answer(400, "an id of 1 to 64 bytes and a body of 1 to 65536\n");
    const body = options.message ? options.message(sent.body, name, room) : sent.body;
    if (body === undefined)
        return answer(422);
    if (size(body) > TEXT)
        return answer(413);
    const [at] = client.publish([{ id: sent.id, body }]);
    return answer(200, `{"e":${at.e},"n":${at.n}}`, "application/json");
}
/** Closes every connection that `name` has to the room `room` of {@link serve}: see
 * `Client.disconnect`, and let `who` refuse them first. */
export function disconnect(room: string, name: string): Disconnected {
    return new Client(`room/${room}`).disconnect(name);
}
