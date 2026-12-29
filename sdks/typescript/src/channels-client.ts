/** Browser-only channel client (ADR 0050): several actors over one
 * WebSocket. No WASI, actor, or Node imports.
 *
 * The client offers `wasmkeep.channels.v1` at the app's channel path; each
 * `subscribe(path)` is one channel, opened by the app's front and nothing
 * else, flowing within its own windows, closing and resuming on its own.
 * When the node does not select the protocol (an older node, or channels
 * off), the client opens one plain socket per channel at `plain(path)`
 * instead, and does not try channels again for five minutes. */

export const PROTOCOL = "wasmkeep.channels.v1";
/** How long a client that fell back to plain sockets keeps them. */
export const FALLBACK_MS = 5 * 60 * 1000;
const MAX_CONTROL = 16384;
const MAX_KEYS = 8;
const MAX_REASON = 123;
const MAX_MESSAGE = 1024 * 1024;
const MAX_WINDOW_BYTES = 4 * 1024 * 1024;
const MAX_WINDOW_MESSAGES = 256;
const U32 = 4294967295;

/** A frame that breaks the protocol, with the close code it gets. */
export class ChannelProtocolError extends Error {
    constructor(readonly code: number, message: string) {
        super(message);
    }
}

export type ServerFrame =
    | { t: "hello"; v: number; max: number; pending: number; w: number; m: number }
    | { t: "open"; c: number }
    | { t: "refused"; c: number; s: number; a: number; r: string }
    | { t: "closed"; c: number; code: number; r: string }
    | { t: "credit"; c: number; n: number; m: number }
    | { t: "going"; d: number }
    | { t: "ignored" };

const protocolError = (why: string) => new ChannelProtocolError(1002, why);
const utf8 = new TextEncoder();
// `ignoreBOM`: a leading U+FEFF is data, as on the plain-socket fallback.
const strictUtf8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

/** Parses one flat JSON object as the protocol allows it: string keys,
 * each once, at most eight; every value a string or an integer. A frame of
 * another shape is a v2's, under a token of its own (ADR 0050, section 2). */
function parseObject(text: string): Map<string, string | number> {
    if (utf8.encode(text).length > MAX_CONTROL) throw protocolError("a control frame over 16384 bytes");
    let i = 0;
    const bad = () => protocolError("a control frame that is not one flat JSON object");
    const space = () => { while (i < text.length && " \t\n\r".includes(text[i])) i++; };
    const str = (): string => {
        if (text[i] !== '"') throw bad();
        i++;
        let out = "";
        for (;;) {
            if (i >= text.length) throw bad();
            const ch = text[i++];
            if (ch === '"') return out;
            if (ch.charCodeAt(0) < 0x20) throw bad();
            if (ch !== "\\") { out += ch; continue; }
            const e = text[i++];
            const simple: Record<string, string> = { '"': '"', "\\": "\\", "/": "/", b: "\b", f: "\f", n: "\n", r: "\r", t: "\t" };
            if (e in simple) { out += simple[e]; continue; }
            if (e !== "u") throw bad();
            const hex = (): number => {
                const h = text.slice(i, i + 4);
                if (!/^[0-9a-fA-F]{4}$/.test(h)) throw bad();
                i += 4;
                return parseInt(h, 16);
            };
            const hi = hex();
            if (hi >= 0xd800 && hi < 0xdc00) {
                if (text[i] !== "\\" || text[i + 1] !== "u") throw bad();
                i += 2;
                const lo = hex();
                if (lo < 0xdc00 || lo >= 0xe000) throw bad();
                out += String.fromCharCode(hi, lo);
            } else if (hi >= 0xdc00 && hi < 0xe000) {
                throw bad();
            } else {
                out += String.fromCharCode(hi);
            }
        }
    };
    const int = (): number => {
        const m = /^-?(0|[1-9][0-9]*)/.exec(text.slice(i));
        if (!m) throw protocolError("a number that is not a JSON integer");
        i += m[0].length;
        if (".eE".includes(text[i] ?? "x")) throw protocolError("a number that is not a JSON integer");
        // Over 30 digits is out of every range.
        if (m[1].length > 30) throw protocolError("a number out of range");
        const n = Number(m[0]);
        // Out of every range when not exact: refused by the ranges.
        return Number.isSafeInteger(n) ? n : Number.MAX_VALUE;
    };
    const out = new Map<string, string | number>();
    space();
    if (text[i++] !== "{") throw bad();
    space();
    if (text[i] === "}") { i++; }
    else for (;;) {
        space();
        const key = str();
        space();
        if (text[i++] !== ":") throw bad();
        space();
        const value = text[i] === '"' ? str() : /[-0-9]/.test(text[i] ?? "") ? int() : (() => { throw bad(); })();
        if (out.has(key)) throw protocolError("a repeated key");
        if (out.size === MAX_KEYS) throw protocolError("more than 8 keys");
        out.set(key, value);
        space();
        const sep = text[i++];
        if (sep === ",") continue;
        if (sep === "}") break;
        throw bad();
    }
    space();
    if (i !== text.length) throw bad();
    return out;
}

/** Parses one control frame from the server (a text message). */
export function parseControl(text: string): ServerFrame {
    const f = parseObject(text);
    const t = f.get("t");
    if (t === undefined) throw protocolError("a control frame without t");
    if (typeof t !== "string") throw protocolError("t is not a string");
    const int = (key: string, lo: number, hi: number, optional = false): number => {
        const v = f.get(key);
        if (v === undefined) {
            if (optional) return 0;
            throw protocolError(`a frame without ${key}`);
        }
        if (typeof v !== "number") throw protocolError("a number that is a string");
        if (v < lo || v > hi) throw protocolError("a number out of range");
        return v;
    };
    const str = (key: string): string => {
        const v = f.get(key) ?? "";
        if (typeof v !== "string") throw protocolError("a string that is a number");
        if (utf8.encode(v).length > MAX_REASON) throw protocolError("a reason over 123 bytes");
        return v;
    };
    switch (t) {
        case "hello":
            return { t, v: int("v", 1, U32), max: int("max", 1, 256), pending: int("pending", 1, 256), w: int("w", 1, MAX_WINDOW_BYTES), m: int("m", 1, MAX_WINDOW_MESSAGES) };
        case "open":
            return { t, c: int("c", 1, U32) };
        case "refused":
            return { t, c: int("c", 1, U32), s: int("s", 100, 599), a: int("a", 0, U32, true), r: str("r") };
        case "closed":
            return { t, c: int("c", 1, U32), code: int("code", 1000, 4999), r: str("r") };
        case "credit": {
            const c = int("c", 1, U32);
            const n = int("n", 1, MAX_WINDOW_BYTES, true), m = int("m", 1, MAX_WINDOW_MESSAGES, true);
            if (!f.has("n") && !f.has("m")) throw protocolError("a credit of nothing");
            return { t, c, n, m };
        }
        case "going":
            return { t, d: int("d", 0, U32) };
        default:
            return { t: "ignored" };
    }
}

/** Parses a data message: its channel, whether it is text, its payload. */
export function parseData(bytes: Uint8Array): { c: number; text: boolean; payload: Uint8Array } {
    if (bytes.length < 5) throw protocolError("data shorter than its header");
    if (bytes[0] > 1) throw protocolError("data of an unknown kind");
    const c = ((bytes[1] << 24) >>> 0) + (bytes[2] << 16) + (bytes[3] << 8) + bytes[4];
    if (c === 0) throw protocolError("data on channel 0");
    const payload = bytes.subarray(5);
    if (payload.length > MAX_MESSAGE) throw new ChannelProtocolError(1009, "message too big");
    if (bytes[0] === 1) {
        try { strictUtf8.decode(payload); }
        catch { throw new ChannelProtocolError(1007, "data marked text is not UTF-8"); }
    }
    return { c, text: bytes[0] === 1, payload };
}

/** A data message for channel `c`. */
export function encodeData(c: number, data: string | Uint8Array): Uint8Array {
    const payload = typeof data === "string" ? utf8.encode(data) : data;
    const out = new Uint8Array(5 + payload.length);
    out[0] = typeof data === "string" ? 1 : 0;
    out[1] = (c >>> 24) & 255; out[2] = (c >>> 16) & 255; out[3] = (c >>> 8) & 255; out[4] = c & 255;
    out.set(payload, 5);
    return out;
}

/** Full jitter, as the room's client protocol (ADR 0040, rule 5): a close
 * with 4801 or 1012 waits at most 2 s the first time. */
export function backoff(k: number, random = Math.random, code?: number): number {
    return random() * (k === 0 && (code === 4801 || code === 1012) ? 2000 : Math.min(30000, 500 * 2 ** Math.min(k, 16)));
}

/** Closes after which a channel subscribes again on its own. */
const RESUBSCRIBE = new Set([4801, 4802, 1012, 1013, 1006]);

export interface Clock {
    now(): number;
    set(fn: () => void, ms: number): unknown;
    clear(id: unknown): void;
}

/** The part of a browser `WebSocket` the client uses. */
export interface WsLike {
    readonly protocol: string;
    binaryType: string;
    onopen: (() => void) | null;
    onmessage: ((event: { data: unknown }) => void) | null;
    onclose: ((event: { code: number; reason: string }) => void) | null;
    onerror: (() => void) | null;
    send(data: string | Uint8Array): void;
    close(code?: number, reason?: string): void;
}

export interface ChannelHandlers {
    /** The channel is open on the socket of generation `gen`. */
    onOpen?(gen: number): void;
    onMessage?(data: string | Uint8Array, gen: number): void;
    /** The channel ended for good (it is not subscribed again). */
    onClose?(code: number, reason: string, gen: number): void;
    /** The front or the actor refused it for good. */
    onRefused?(status: number, reason: string, gen: number): void;
}

export interface SubscribeOptions {
    /** The window the client gives the server: bytes and messages. */
    bytes?: number;
    messages?: number;
}

export interface ChannelClientOptions {
    /** The app's channel socket URL (`wss://host/channels`). */
    url: string;
    /** The plain socket URL for a channel's path, for the fallback. */
    plain(path: string): string;
    socket?: (url: string, protocols?: string[]) => WsLike;
    clock?: Clock;
    random?: () => number;
    onState?(state: "connecting" | "channels" | "plain" | "disconnected" | "closed"): void;
    onError?(error: unknown): void;
}

/** A channel's path, or a function giving it at each subscribe: a room
 * puts its position in the query (ADR 0040, section 6, rule 5). */
export type ChannelPath = string | (() => string);

/** One channel the app holds, across sockets and generations. */
export class Channel {
    /** Messages waiting for the server's window, oldest first. */
    private waiting: (string | Uint8Array)[] = [];
    /** @internal */ sub?: Sub;
    /** @internal */ plain?: WsLike;
    /** @internal */ plainOpen = false;
    /** @internal */ k = 0;
    /** @internal */ ended = false;
    /** @internal */ timer?: unknown;
    constructor(private client: ChannelClient, private where: ChannelPath, /** @internal */ readonly handlers: ChannelHandlers, /** @internal */ readonly options: SubscribeOptions) {}
    /** The path the next subscribe names. */
    get path(): string { return typeof this.where === "string" ? this.where : this.where(); }
    /** The generation of the socket the channel is open on, if open. */
    get generation(): number | undefined { return this.sub?.state === "open" ? this.sub.conn.gen : undefined; }
    /** Sends `data` (a string is a text message): at once when the server's
     * window allows, else when it gives credit. At most 1,024 wait. */
    send(data: string | Uint8Array) {
        if (this.ended) throw Error("channel closed");
        if (this.waiting.length >= 1024) throw Error("too many messages waiting for the server's window");
        this.waiting.push(data);
        this.flush();
    }
    /** @internal */ flush() {
        if (this.plain) {
            // A plain socket takes messages once open, not before.
            while (this.plainOpen && this.waiting.length) this.plain.send(this.waiting.shift()!);
            return;
        }
        const s = this.sub;
        if (!s || s.state !== "open") return;
        while (this.waiting.length && s.hostMessages > 0 && s.hostBytes > 0) {
            const data = this.waiting.shift()!;
            const frame = encodeData(s.c, data);
            s.hostMessages -= 1;
            s.hostBytes -= frame.length - 5;
            s.conn.send(frame);
        }
    }
    /** Ends the channel (an `unsub`, or the plain socket's close). `code`
     * is 1000 or 3000 to 4999, as a browser allows. */
    close(code = 1000, reason = "") {
        if (code !== 1000 && (code < 3000 || code > 4999)) throw new RangeError("close code 1000 or 3000 to 4999");
        if (utf8.encode(reason).length > MAX_REASON) throw new RangeError("a reason over 123 bytes");
        if (this.ended) return;
        this.ended = true;
        this.client.forget(this, code, reason);
    }
}

/** One channel on one socket: a number, a state, its windows. */
class Sub {
    state: "pending" | "open" | "closing" = "pending";
    /** Holds one of the socket's `pending` slots, until its first answer
     * (open, refused or closed). Independent of `state`: a pending sub that
     * is cancelled keeps its slot until the host answers. */
    slot = true;
    hostBytes: number;
    hostMessages: number;
    owedBytes = 0;
    owedMessages = 0;
    constructor(readonly conn: Conn, readonly c: number, readonly channel: Channel, readonly window: { bytes: number; messages: number }) {
        this.hostBytes = conn.hello?.w ?? 65536;
        this.hostMessages = conn.hello?.m ?? 16;
    }
}

/** One channel socket, a generation. */
class Conn {
    hello?: Extract<ServerFrame, { t: "hello" }>;
    next = 1;
    subs = new Map<number, Sub>();
    inFlight = 0;
    queue: Channel[] = [];
    going = false;
    open = false;
    dead = false;
    constructor(readonly gen: number, readonly ws: WsLike) {}
    send(data: string | Uint8Array) {
        if (!this.dead) this.ws.send(data);
    }
}

/** Call `subscribe` for each channel; `close()` ends them all. */
export class ChannelClient {
    private clock: Clock;
    private random: () => number;
    private channels = new Set<Channel>();
    private conn?: Conn;
    /** The older socket, after `going`, until its channels have moved. */
    private old?: Conn;
    private generation = 0;
    private attempt = 0;
    private fallbackUntil = 0;
    private stopped = false;
    private reconnect?: unknown;
    constructor(private options: ChannelClientOptions) {
        this.clock = options.clock ?? { now: Date.now, set: (fn, ms) => setTimeout(fn, ms), clear: id => clearTimeout(id as ReturnType<typeof setTimeout>) };
        this.random = options.random ?? Math.random;
    }
    private socket(url: string, protocols?: string[]): WsLike {
        const make = this.options.socket ?? ((u, p) => new WebSocket(u, p) as unknown as WsLike);
        const ws = make(url, protocols);
        ws.binaryType = "arraybuffer";
        return ws;
    }
    /** Whether new channels use plain sockets now (the fallback). */
    get plain(): boolean { return this.clock.now() < this.fallbackUntil; }
    subscribe(path: ChannelPath, handlers: ChannelHandlers = {}, options: SubscribeOptions = {}): Channel {
        if (this.stopped) throw Error("client closed");
        const ch = new Channel(this, path, handlers, options);
        this.channels.add(ch);
        this.place(ch);
        return ch;
    }
    close() {
        this.stopped = true;
        for (const ch of [...this.channels]) ch.close(1000, "");
        if (this.reconnect !== undefined) this.clock.clear(this.reconnect);
        for (const c of [this.conn, this.old]) if (c) { c.dead = true; c.ws.close(1000); }
        this.conn = this.old = undefined;
        this.options.onState?.("closed");
    }
    /** Puts `ch` on the current socket (opening one) or on a plain socket. */
    private place(ch: Channel) {
        if (ch.ended || this.stopped) return;
        // Placed now: a delay still running for it would place it twice.
        if (ch.timer !== undefined) { this.clock.clear(ch.timer); ch.timer = undefined; }
        if (this.plain) return this.openPlain(ch);
        const conn = this.conn ?? this.connect();
        // Already pending or open on this socket.
        if (ch.sub?.conn === conn) return;
        if (!conn.queue.includes(ch)) conn.queue.push(ch);
        this.pump(conn);
    }
    private connect(): Conn {
        const gen = ++this.generation;
        this.options.onState?.("connecting");
        const ws = this.socket(this.options.url, [PROTOCOL]);
        const conn = new Conn(gen, ws);
        this.conn = conn;
        ws.onopen = () => {
            if (conn.dead) return;
            // No protocol selected: an older node, or channels off. Nothing
            // may be sent on this socket: channel frames would reach an
            // actor as messages.
            if (ws.protocol !== PROTOCOL) {
                conn.dead = true;
                ws.close(1000);
                return this.fallBack(conn);
            }
            conn.open = true;
            this.options.onState?.("channels");
        };
        ws.onmessage = e => this.onMessage(conn, e.data);
        ws.onclose = e => this.onClose(conn, e.code);
        ws.onerror = () => { if (!conn.open && !conn.dead) { conn.dead = true; this.fallBack(conn); } };
        return conn;
    }
    /** The channel socket failed or got no protocol: one plain socket per
     * channel, and channels not tried again for five minutes. */
    private fallBack(conn: Conn) {
        if (this.conn === conn) this.conn = undefined;
        this.fallbackUntil = this.clock.now() + FALLBACK_MS;
        this.options.onState?.("plain");
        for (const ch of this.channels) if (!ch.sub || ch.sub.conn === conn) { ch.sub = undefined; this.openPlain(ch); }
    }
    private openPlain(ch: Channel) {
        if (ch.ended || ch.plain) return;
        const ws = this.socket(this.options.plain(ch.path));
        ch.plain = ws;
        ch.plainOpen = false;
        const gen = 0;
        let opened = false;
        ws.onopen = () => { opened = true; ch.plainOpen = true; ch.k = 0; ch.handlers.onOpen?.(gen); ch.flush(); };
        ws.onmessage = e => ch.handlers.onMessage?.(typeof e.data === "string" ? e.data : new Uint8Array(e.data as ArrayBuffer), gen);
        ws.onclose = e => {
            if (ch.plain !== ws) return;
            ch.plain = undefined;
            ch.plainOpen = false;
            // Plain sockets failing too: an outage, which proves nothing
            // about channels; the next attempt may try them again.
            if (!opened) this.fallbackUntil = 0;
            this.again(ch, e.code, "", gen);
        };
        ws.onerror = () => ws.close();
    }
    /** After a close or refusal that resumes: subscribe again later. */
    private again(ch: Channel, code: number, reason: string, gen: number, wait = 0) {
        if (ch.ended || this.stopped) return;
        if (!RESUBSCRIBE.has(code) && wait === 0) {
            ch.ended = true;
            this.channels.delete(ch);
            ch.handlers.onClose?.(code, reason, gen);
            return;
        }
        const delay = wait + backoff(ch.k++, this.random, code === 1013 ? 4802 : code);
        if (ch.timer !== undefined) this.clock.clear(ch.timer);
        ch.timer = this.clock.set(() => { ch.timer = undefined; this.place(ch); }, delay);
    }
    /** Subscribes what waits on `conn`, `hello.pending` at a time. */
    private pump(conn: Conn) {
        if (!conn.hello || conn.dead || conn.going) return;
        while (conn.queue.length && conn.inFlight < conn.hello.pending && conn.subs.size < conn.hello.max) {
            const ch = conn.queue.shift()!;
            if (ch.ended) continue;
            const c = conn.next++;
            const window = { bytes: Math.min(ch.options.bytes ?? 65536, MAX_WINDOW_BYTES), messages: Math.min(ch.options.messages ?? 32, MAX_WINDOW_MESSAGES) };
            const sub = new Sub(conn, c, ch, window);
            conn.subs.set(c, sub);
            conn.inFlight++;
            if (!ch.sub || ch.sub.conn === conn) ch.sub = sub;
            conn.send(JSON.stringify({ t: "sub", c, p: ch.path, w: window.bytes, m: window.messages }));
        }
    }
    /** Gives back `s`'s pending slot, once, and starts what waits. */
    private release(conn: Conn, s: Sub) {
        if (!s.slot) return;
        s.slot = false;
        conn.inFlight--;
        this.pump(conn);
    }
    private onMessage(conn: Conn, data: unknown) {
        if (conn.dead) return;
        try {
            if (typeof data === "string") this.onControl(conn, parseControl(data));
            else this.onData(conn, parseData(new Uint8Array(data as ArrayBuffer)));
        } catch (e) {
            this.options.onError?.(e);
            conn.dead = true;
            // A browser closes only with 1000 or 3000 to 4999: no code.
            conn.ws.close();
            this.onClose(conn, 1006);
        }
    }
    private onControl(conn: Conn, f: ServerFrame) {
        switch (f.t) {
            case "ignored": return;
            case "hello":
                conn.hello = f;
                for (const s of conn.subs.values()) { s.hostBytes = f.w; s.hostMessages = f.m; }
                this.attempt = 0;
                return this.pump(conn);
            case "going": {
                // Move: a new socket, each channel subscribed there; the old
                // one is kept until each channel opened on the new one.
                conn.going = true;
                if (this.conn === conn) {
                    this.old = conn;
                    this.conn = undefined;
                    const next = this.connect();
                    for (const ch of this.channels) if (ch.sub?.conn === conn) next.queue.push(ch);
                    next.queue.push(...conn.queue.filter(ch => !next.queue.includes(ch)));
                    conn.queue = [];
                }
                return;
            }
        }
        const s = conn.subs.get(f.c);
        if (!s) return; // stale: the two ends crossed
        const ch = s.channel;
        switch (f.t) {
            case "open": {
                const cancelled = s.state === "closing"; // unsub crossed this open
                this.release(conn, s);
                if (cancelled) return;
                s.state = "open";
                // A channel moving to a newer socket switches now, and its
                // old channel goes; frames of the old generation are dropped.
                const before = ch.sub;
                if (before && before !== s) {
                    if (before.conn.gen > conn.gen) {
                        conn.send(JSON.stringify({ t: "unsub", c: s.c }));
                        s.state = "closing";
                        return;
                    }
                    before.state = "closing";
                    before.conn.send(JSON.stringify({ t: "unsub", c: before.c }));
                }
                ch.sub = s;
                ch.k = 0;
                ch.handlers.onOpen?.(conn.gen);
                ch.flush();
                this.retire();
                return;
            }
            case "credit":
                s.hostBytes = Math.min(s.hostBytes + f.n, MAX_WINDOW_BYTES);
                s.hostMessages = Math.min(s.hostMessages + f.m, MAX_WINDOW_MESSAGES);
                return ch.flush();
            case "refused":
                conn.subs.delete(f.c);
                this.release(conn, s);
                if (ch.sub === s) ch.sub = undefined;
                if (f.a > 0 || f.s === 503 || f.s === 409 || f.s === 429) return this.again(ch, 1013, f.r, conn.gen, f.a * 1000);
                ch.ended = true;
                this.channels.delete(ch);
                return ch.handlers.onRefused?.(f.s, f.r, conn.gen);
            case "closed":
                conn.subs.delete(f.c);
                this.release(conn, s);
                // An established channel that closes frees room under `max`.
                this.pump(conn);
                if (ch.sub !== s) return this.retire(); // an old generation's channel
                ch.sub = undefined;
                if (ch.ended) return;
                return this.again(ch, f.code, f.r, conn.gen);
        }
    }
    private onData(conn: Conn, d: { c: number; text: boolean; payload: Uint8Array }) {
        const s = conn.subs.get(d.c);
        if (!s || s.state !== "open" || s.channel.sub !== s) return;
        const ch = s.channel;
        ch.handlers.onMessage?.(d.text ? strictUtf8.decode(d.payload) : d.payload.slice(), conn.gen);
        // The window given back, half a window at a time.
        s.owedBytes += d.payload.length;
        s.owedMessages += 1;
        if (s.owedMessages * 2 >= s.window.messages || s.owedBytes * 2 >= s.window.bytes) {
            const n = Math.min(s.owedBytes, MAX_WINDOW_BYTES), m = Math.min(s.owedMessages, MAX_WINDOW_MESSAGES);
            const credit: Record<string, number | string> = { t: "credit", c: s.c };
            if (n > 0) credit.n = n;
            if (m > 0) credit.m = m;
            conn.send(JSON.stringify(credit));
            s.owedBytes -= n;
            s.owedMessages -= m;
        }
    }
    /** Closes the old socket once no channel is left on it. */
    private retire() {
        const old = this.old;
        if (old && ![...old.subs.values()].some(s => s.state !== "closing" && s.channel.sub === s)) {
            this.old = undefined;
            old.dead = true;
            old.ws.close(1000);
        }
    }
    private onClose(conn: Conn, code: number) {
        const wasDead = conn.dead;
        conn.dead = true;
        if (!conn.open && !wasDead && this.conn === conn) return this.fallBack(conn);
        if (this.old === conn) this.old = undefined;
        const lost = [...this.channels].filter(ch => ch.sub?.conn === conn || conn.queue.includes(ch));
        if (this.conn === conn) this.conn = undefined;
        if (this.stopped) return;
        for (const ch of lost) ch.sub = undefined;
        if (!lost.length) return;
        this.options.onState?.("disconnected");
        // A lost socket has one counter of its own; once open again the
        // channels subscribe there, `pending` at a time. Every channel that
        // is nowhere then, not this socket's alone: the delay replaces that
        // of a socket lost just before (both sockets of a move, say), whose
        // channels would wait for ever.
        const delay = backoff(this.attempt++, this.random, code);
        if (this.reconnect !== undefined) this.clock.clear(this.reconnect);
        this.reconnect = this.clock.set(() => {
            this.reconnect = undefined;
            for (const ch of this.channels)
                if (!ch.sub && !ch.plain && ch.timer === undefined) this.place(ch);
        }, delay);
    }
    /** @internal */ forget(ch: Channel, code: number, reason: string) {
        this.channels.delete(ch);
        if (ch.timer !== undefined) this.clock.clear(ch.timer);
        if (ch.plain) { const p = ch.plain; ch.plain = undefined; p.close(code, reason); }
        for (const conn of [this.conn, this.old]) {
            if (!conn) continue;
            conn.queue = conn.queue.filter(c => c !== ch);
            for (const s of conn.subs.values()) {
                if (s.channel === ch && s.state !== "closing") {
                    s.state = "closing";
                    const unsub: Record<string, number | string> = { t: "unsub", c: s.c, code };
                    if (reason) unsub.r = reason;
                    conn.send(JSON.stringify(unsub));
                }
            }
        }
        ch.sub = undefined;
    }
}
