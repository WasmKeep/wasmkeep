/** Browser-only room transport: no WASI, actor, or Node imports. */
import type { Position, Item } from "./room-history";
export type { Position } from "./room-history";
import type { History } from "./room-history";
import { Outbox, type Outgoing } from "./room-outbox";
export { SendError, type Outgoing } from "./room-outbox";
export { historyJSON, type History } from "./room-history";
export type Frame = {
    t: "m";
    e: number;
    b: number;
    n: number;
    m: Item[];
} | {
    t: "ready";
    e: number;
    /** Set when an edge woken from hibernation announces where its stream
     * starts to a socket already open: the epoch's base, as in an `m` frame. */
    b?: number;
    /** `null` from an edge that has had no push yet, as one that has just started in a quiet
     * room: the client asks the history, a new one from its beginning. */
    n: number | null;
} | {
    t: "behind";
    e: number;
    n: number;
} | {
    /** `n: null`: the edge knows no head yet (a keepalive only). */
    t: "pong";
    e: number;
    n: number | null;
};
export interface ReceiverOptions {
    history(after?: Position, signal?: AbortSignal): Promise<History>;
    onMessage?(p: Position, body: string, id?: string, at?: number): void;
    /** An item discarded because its position was already applied. */
    onRepeat?(p: Position): void;
    onLost?(first: number, last: number): void;
    onReset?(p: Position): void;
}
const integer = (n: unknown): n is number => typeof n === "number" && Number.isSafeInteger(n) && n >= 0;
const position = (p: any): p is Position => p && integer(p.e) && integer(p.n);
function validateFrame(f: any): asserts f is Frame {
    if (!f || !integer(f.e))
        throw Error("invalid frame");
    if (f.t === "m") {
        if (!integer(f.b) || !integer(f.n) || f.n === 0 || !Array.isArray(f.m) || !f.m.length ||
            !integer(f.n + f.m.length - 1) || f.m.some((m: any) => !m || !integer(m.a) || typeof m.d !== "string" || (m.i !== undefined && typeof m.i !== "string")))
            throw Error("invalid message frame");
    }
    else if (!["ready", "behind", "pong"].includes(f.t) || !(integer(f.n) || (f.t !== "behind" && f.n === null)) ||
        (f.t === "ready" && f.b !== undefined && (!integer(f.b) || f.n === null)))
        throw Error("invalid control frame");
}
function validateHistory(h: any): asserts h is History {
    if (!h || !position(h.head) || typeof h.more !== "boolean" || !Array.isArray(h.messages) ||
        (h.lost !== undefined && (!integer(h.lost?.e) || !integer(h.lost?.base))) ||
        (h.reset !== undefined && !position(h.reset)) ||
        h.messages.some((m: any) => !m || !position(m.position) || !integer(m.at) || typeof m.body !== "string" || (m.id !== undefined && typeof m.id !== "string")))
        throw Error("invalid history");
}
/** The rows of a full history page, as the front serves it by default. */
export const HISTORY_PAGE = 256;
export function backoff(k: number, random = Math.random, closeCode?: number): number {
    return random() * (k === 0 && (closeCode === 4801 || closeCode === 1012) ? 2000 : Math.min(30000, 500 * 2 ** Math.min(k, 16)));
}
/** A position as a server reads it. A client before 0.26 that was told a reset in a room with
 * no message came to hold `n: -1`, and an app can have kept that: it was at 0. */
const held = (p?: Position): Position | undefined => p && p.n < 0 ? { e: p.e, n: 0 } : p;
export function joinURL(url: string, last?: Position): string {
    const u = new URL(url);
    last = held(last);
    if (last) {
        u.searchParams.set("e", String(last.e));
        u.searchParams.set("n", String(last.n));
    }
    return u.toString();
}
/** Serializes live frames behind gap recovery, including multi-page history. */
export class Receiver {
    last?: Position;
    private work?: Promise<void>;
    private queue: {
        frame: Frame;
        bytes: number;
    }[] = [];
    private bytes = 0;
    private abort = new AbortController();
    /** Includes the in-flight frame. Strings are conservatively charged as UTF-16. */
    get pending() { return { frames: this.queue.length, bytes: this.bytes }; }
    constructor(private options: ReceiverOptions, last?: Position) { this.last = held(last); }
    cancel() {
        this.abort.abort();
        this.abort = new AbortController();
        this.queue = [];
        this.bytes = 0;
        this.work = undefined;
    }
    receive(frame: Frame): Promise<void> {
        validateFrame(frame);
        const bytes = 128 + (frame.t === "m" ? frame.m.reduce((n, m) => n + 64 + 2 * (m.d.length + (m.i?.length ?? 0)), 0) : 0);
        if (this.queue.length >= 64 || this.bytes + bytes > 1024 * 1024) {
            this.cancel();
            throw Error("live backlog overflow");
        }
        this.queue.push({ frame, bytes });
        this.bytes += bytes;
        if (!this.work) {
            const signal = this.abort.signal;
            this.work = Promise.resolve().then(async () => {
                try {
                    while (this.queue.length) {
                        signal.throwIfAborted();
                        const item = this.queue[0];
                        await this.apply(item.frame, signal);
                        signal.throwIfAborted();
                        this.queue.shift();
                        this.bytes -= item.bytes;
                    }
                }
                catch (error) {
                    if (!signal.aborted)
                        this.cancel();
                    throw error;
                }
                finally {
                    if (!signal.aborted)
                        this.work = undefined;
                }
            });
        }
        return this.work;
    }
    private message(p: Position, body: string, id?: string, at?: number) {
        if (this.last && (p.e < this.last.e || (p.e === this.last.e && p.n <= this.last.n))) {
            this.options.onRepeat?.(p);
            return;
        }
        this.options.onMessage?.(p, body, id, at);
        this.last = p;
    }
    private async recover(signal: AbortSignal) {
        // The app was told a reset in this recovery: the page goes on from where the room says.
        let reset = false;
        for (;;) {
            const before = this.last;
            const h = await this.options.history(this.last, signal);
            signal.throwIfAborted();
            validateHistory(h);
            if (h.lost) {
                if (this.last && h.lost.base < this.last.n)
                    this.options.onLost?.(h.lost.base + 1, this.last.n);
                this.last = { e: h.lost.e, n: h.lost.base };
            }
            if (h.reset) {
                this.options.onReset?.(h.reset);
                // One before the first message that follows. A room before 0.26 with no message
                // names its head, at 0 too: no position is below 0.
                this.last = { e: h.reset.e, n: Math.max(0, h.reset.n - 1) };
                reset = true;
            }
            for (const m of h.messages) {
                // HTTP history is authoritative; a current-epoch head can precede
                // retained rows whose original identity belongs to an older epoch.
                if (this.last && m.position.n <= this.last.n) {
                    this.options.onRepeat?.(m.position);
                    continue;
                }
                if (this.last && m.position.n !== this.last.n + 1)
                    throw Error("invalid history gap");
                this.options.onMessage?.(m.position, m.body, m.id, m.at);
                this.last = m.position;
            }
            if (h.more && before?.e === this.last?.e && before?.n === this.last?.n)
                throw Error("invalid history progress");
            if (!h.more) {
                // A clean epoch change with no new messages still advances the epoch. After a
                // reset the head is where the page stands, whatever the reset named: a room
                // before 0.26 with no message names the head itself, one before which is not it.
                if (!this.last || h.head.n === this.last.n || (reset && this.last.n < h.head.n))
                    this.last = h.head;
                return;
            }
        }
    }
    private async apply(f: Frame, signal: AbortSignal) {
        signal.throwIfAborted();
        if (f.t === "ready" && !this.last && f.n !== null) {
            this.last = { e: f.e, n: f.n };
            return;
        }
        // A pong with no head (an edge woken with no push yet) is a keepalive.
        if (f.t === "pong" && f.n === null)
            return;
        // A woken edge announces where its stream starts (ADR 0040, section 5):
        // the next epoch's base applies as in rule 2, and only a position past
        // the client's own is a gap.
        if (f.t === "ready" && f.b !== undefined && f.n !== null && this.last) {
            if (f.e === this.last.e + 1) {
                if (f.b < this.last.n) {
                    this.options.onLost?.(f.b + 1, this.last.n);
                    this.last = { e: f.e, n: f.b };
                }
                else
                    this.last = { e: f.e, n: this.last.n };
            }
            if (f.e !== this.last.e || f.n > this.last.n)
                await this.recover(signal);
            signal.throwIfAborted();
            return;
        }
        if (f.t !== "m") {
            if (f.t === "behind" || f.n === null || !this.last || f.e !== this.last.e || f.n !== this.last.n)
                await this.recover(signal);
            signal.throwIfAborted();
            return;
        }
        if (!this.last || f.e > this.last.e + 1)
            await this.recover(signal);
        signal.throwIfAborted();
        if (this.last && f.e === this.last.e + 1) {
            if (f.b < this.last.n) {
                this.options.onLost?.(f.b + 1, this.last.n);
                this.last = { e: f.e, n: f.b };
            }
            else
                this.last = { e: f.e, n: this.last.n };
        }
        if (this.last && f.e < this.last.e) {
            for (let i = 0; i < f.m.length && f.n + i <= this.last.n; i++)
                this.options.onRepeat?.({ e: f.e, n: f.n + i });
            if (f.n + f.m.length - 1 > this.last.n)
                await this.recover(signal);
            signal.throwIfAborted();
            return;
        }
        if (!this.last || f.n > this.last.n + 1)
            await this.recover(signal);
        signal.throwIfAborted();
        for (let i = 0; i < f.m.length; i++) {
            const m = f.m[i], p = { e: f.e, n: f.n + i };
            if (this.last && p.e === this.last.e && p.n > this.last.n + 1)
                throw Error("history did not fill gap");
            this.message(p, m.d, m.i, m.a);
        }
    }
}
export interface Clock {
    now(): number;
    set(fn: () => void, ms: number): unknown;
    clear(id: unknown): void;
}
export interface Socket {
    onopen: (() => void) | null;
    onmessage: ((event: {
        data: string;
    }) => void) | null;
    onclose: ((event: {
        code: number;
    }) => void) | null;
    onerror: (() => void) | null;
    send(s: string): void;
    close(): void;
}
/** `signed-out`: the front does not let this page in, or no longer. `ended`: the app closed
 * the connection because its access was taken away (4403). Both are final until `connect()`. */
export type State = "connecting" | "ready" | "disconnected" | "signed-out" | "ended" | "closed";
/** The close code of an app that takes access away (ADR 0050, section 3). */
export const REVOKED = 4403;
/** Calls `wake` when the page is looked at again, or its network is back: a page that
 * slept has a socket that may be long dead. Returns what stops it; outside a page nothing. */
export function pageWakes(wake: () => void): () => void {
    const page = typeof document === "undefined" ? undefined : document;
    const seen = () => { if (page?.visibilityState === "visible") wake(); };
    page?.addEventListener("visibilitychange", seen);
    globalThis.addEventListener?.("online", wake);
    return () => {
        page?.removeEventListener("visibilitychange", seen);
        globalThis.removeEventListener?.("online", wake);
    };
}
/** The front answered 401 or 403, twice. */
class SignedOut extends Error {
}
const denied = (status: number) => status === 401 || status === 403;
/** How long until it is asked again: once, a proxy or a firewall can say so to somebody
 * who is signed in. */
const confirm = (random: () => number) => 1000 + random() * 2000;
export interface ClientOptions extends Omit<ReceiverOptions, "history"> {
    join: string;
    history: string;
    /** For `send`: where a message goes, as `POST` with `{"id": ..., "body": ...}`; the front
     * answers its position. Or a function, for a front with routes of its own: only the status
     * of what it answers counts. It gives the room the same id at each call. */
    publish?: string | ((message: Outgoing, signal: AbortSignal) => Promise<Response>);
    last?: Position;
    random?: () => number;
    clock?: Clock;
    socket?: (url: string) => Socket;
    fetch?: typeof fetch;
    /** When to look whether the connection still lives: `pageWakes` if not given. */
    wakes?: (wake: () => void) => () => void;
    onState?: (state: State) => void;
    /** After each join: all until `last` was read. What is published later comes by `onMessage`. */
    onCaughtUp?: (last: Position) => void;
    onError?: (error: unknown) => void;
}
/** An id nobody guesses. `crypto.randomUUID` is only there on https and localhost. */
function newId(): string {
    return Array.from(crypto.getRandomValues(new Uint8Array(16)), b => b.toString(16).padStart(2, "0")).join("");
}
/** Call connect() to start and close() to cancel transport and pending retries. */
export class RoomClient {
    readonly receiver: Receiver;
    private clock: Clock;
    private random: () => number;
    private socket?: Socket;
    private timers = new Set<unknown>();
    private heartbeat?: unknown;
    private stable?: unknown;
    /** The next attempt, while it waits, and when it comes. */
    private retry?: { id: unknown; at: number };
    /** When the page was last looked at again. */
    private woke = -Infinity;
    /** Asks the open socket whether it lives, unless it just said so. */
    private ask?: () => void;
    private unwatch?: () => void;
    private opened = false;
    /** Joins in a row that did not open, and whether the front is asked why. */
    private refused = 0;
    private asking = false;
    private stopped = true;
    private attempt = 0;
    private generation = 0;
    private abort = new AbortController();
    private outbox: Outbox;
    constructor(private options: ClientOptions) {
        this.clock = options.clock ?? { now: Date.now, set: (fn, ms) => setTimeout(fn, ms), clear: id => clearTimeout(id as ReturnType<typeof setTimeout>) };
        this.random = options.random ?? Math.random;
        this.receiver = new Receiver({ ...options, history: (p, signal) => this.history(p, signal),
            onMessage: (p, body, id, at) => {
                options.onMessage?.(p, body, id, at);
                this.outbox.arrived(p, body, id);
            },
            onReset: p => {
                options.onReset?.(p);
                this.outbox.reset();
            },
        }, options.last);
        this.outbox = new Outbox({
            post: message => this.post(message),
            later: (fn, ms) => { this.later(fn, ms); },
            pause: tries => backoff(tries, this.random),
            confirm: () => confirm(this.random),
            signedOut: () => this.stop("signed-out", 401),
        });
    }
    get last() { return this.receiver.last; }
    private later(fn: () => void, ms: number) {
        const id = this.clock.set(() => { this.timers.delete(id); fn(); }, ms);
        this.timers.add(id);
        return id;
    }
    private cancel(id: unknown) { this.clock.clear(id); this.timers.delete(id); }
    connect() {
        if (!this.stopped)
            return;
        this.stopped = false;
        this.abort = new AbortController();
        this.attempt = this.refused = 0;
        this.asking = false;
        this.unwatch = (this.options.wakes ?? pageWakes)(() => this.wake());
        this.open();
    }
    close() { this.stop("closed"); }
    /** Sends `body` once the room is there, after what was sent before it. Again under the same
     * `id` until there is an answer, so the room has it once. Resolves with its position, if
     * the front tells it. Rejects with a `SendError`: with `unknown` the room may have it, and
     * the same id is safe to use again for as long as the room keeps the message.
     *
     * While the room is away a message waits, however long that takes. Nothing waits across
     * `close()`, a sign-out, or a reload of the page. **When another user signs in, call
     * `close()` first and make a new client:** what waits would go out as that user. */
    send(body: string, id = newId()): Promise<Position | undefined> {
        if (this.options.publish === undefined)
            throw Error("`publish` is not set");
        const sent = this.outbox.send({ id, body });
        if (this.stopped)
            this.outbox.stop();
        return sent;
    }
    private async post(message: Outgoing) {
        const to = this.options.publish!, { signal } = this.abort;
        const send = typeof to === "function" ? (cut: AbortSignal) => to(message, cut) : (cut: AbortSignal) =>
            (this.options.fetch ?? fetch)(to, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(message), signal: cut });
        const { status, retry, text } = await this.request(send, signal);
        let said: any;
        try {
            said = JSON.parse(text ?? "");
        }
        catch { /* a front that does not tell */ }
        const at = Array.isArray(said) ? said[0] : said;
        return { status, retry, position: position(at) ? { e: at.e, n: at.n } : undefined };
    }
    private stop(state: State, status?: number) {
        this.stopped = true;
        this.generation++;
        this.abort.abort();
        this.receiver.cancel();
        for (const id of this.timers)
            this.clock.clear(id);
        this.timers.clear();
        this.unwatch?.();
        this.unwatch = this.retry = this.ask = undefined;
        this.opened = false;
        this.socket?.close();
        this.outbox.stop(status);
        this.options.onState?.(state);
    }
    private wake() {
        if (this.stopped)
            return;
        this.woke = this.clock.now();
        this.ask?.();
        const at = this.clock.now() + this.random() * 2000;
        if (this.retry && at < this.retry.at) {
            this.cancel(this.retry.id);
            this.again(at);
        }
    }
    private again(at: number) {
        const id = this.later(() => { this.retry = undefined; this.open(); }, at - this.clock.now());
        this.retry = { id, at };
    }
    /** A browser sees 1006 for a join that the front refused and for a server that is not
     * there. The history is behind the same door and tells. Not at the first failure: a
     * node that restarts would get twice the requests. */
    private async why() {
        if (++this.refused < 2 || this.asking)
            return;
        this.asking = true;
        const { signal } = this.abort;
        try {
            const url = new URL(this.options.history);
            url.searchParams.set("limit", "1");
            for (let times = 0; !signal.aborted && !this.opened && denied((await this.get(url, signal)).status);) {
                if (++times === 2 && !signal.aborted && !this.opened)
                    return this.stop("signed-out");
                await this.wait(confirm(this.random), signal);
            }
        }
        catch { /* not there: the next join tells */ }
        finally {
            if (!signal.aborted)
                this.asking = false;
        }
    }
    private open() {
        if (this.stopped)
            return;
        const generation = ++this.generation;
        this.options.onState?.("connecting");
        let ended = false;
        const disconnected = (code: number) => {
            if (ended || generation !== this.generation || this.stopped)
                return;
            ended = true;
            this.ask = undefined;
            if (code === REVOKED)
                return this.stop("ended");
            const wasOpen = this.opened;
            this.opened = false;
            this.outbox.pause();
            this.receiver.cancel();
            this.cancel(this.heartbeat);
            this.cancel(this.stable);
            this.options.onState?.("disconnected");
            // Tabs that wake together find their sockets dead together: spread like the
            // clients of an edge that moved.
            const now = this.clock.now();
            this.again(now + backoff(this.attempt++, this.random, now - this.woke < 15000 ? 4801 : code));
            if (!wasOpen)
                void this.why();
        };
        try {
            const ws = this.socket = (this.options.socket ?? (url => new WebSocket(url) as unknown as Socket))(joinURL(this.options.join, this.last));
            let heard = 0, asked = false;
            const ping = () => {
                this.cancel(this.heartbeat);
                try {
                    ws.send('{"t":"ping"}');
                }
                catch {
                    disconnected(1006);
                    ws.close();
                    return;
                }
                asked = true;
                this.heartbeat = this.later(() => { disconnected(1006); ws.close(); }, 10000);
            };
            const keepalive = () => {
                heard = this.clock.now();
                asked = false;
                this.cancel(this.heartbeat);
                this.heartbeat = this.later(ping, 45000);
            };
            ws.onopen = () => {
                if (ended || generation !== this.generation || this.stopped)
                    return;
                this.opened = true;
                this.refused = 0;
                this.ask = () => {
                    if (!asked && this.clock.now() - heard >= 10000)
                        ping();
                };
                keepalive();
            };
            ws.onmessage = event => {
                if (ended || generation !== this.generation)
                    return;
                keepalive();
                try {
                    const frame = JSON.parse(event.data) as Frame;
                    validateFrame(frame);
                    const work = this.receiver.receive(frame);
                    // A `ready` with `b` is a woken edge's announcement on
                    // this connection, not a new one.
                    if (frame.t === "ready" && frame.b === undefined) {
                        this.options.onState?.("ready");
                        this.cancel(this.stable);
                        // Rule 5: `k` returns to 0 once the connection has
                        // stayed ready for 10 s after its history caught up,
                        // never while it is still behind.
                        void work.then(() => {
                            if (!ended && generation === this.generation && !this.stopped) {
                                this.outbox.open(this.last);
                                if (this.last)
                                    this.options.onCaughtUp?.(this.last);
                                this.cancel(this.stable);
                                this.stable = this.later(() => { this.attempt = 0; }, 10000);
                            }
                        }, () => { });
                    }
                    void work.catch(e => {
                        if (ended || generation !== this.generation || this.stopped)
                            return;
                        if (e instanceof SignedOut)
                            return this.stop("signed-out");
                        this.options.onError?.(e);
                        disconnected(1006);
                        ws.close();
                    });
                }
                catch (e) {
                    this.options.onError?.(e);
                    disconnected(1006);
                    ws.close();
                }
            };
            ws.onclose = e => disconnected(e.code);
            ws.onerror = () => { disconnected(1006); ws.close(); };
        }
        catch (e) {
            this.options.onError?.(e);
            disconnected(1006);
        }
    }
    /** The `limit` the next history request asks for: halved after each
     * 5xx but 503 (a page the front could not serve in its budget), doubled back
     * after each answer, up to the front's own page. */
    private limit = HISTORY_PAGE;
    private history(p?: Position, recovery?: AbortSignal): Promise<History> {
        const signal = AbortSignal.any([this.abort.signal, ...(recovery ? [recovery] : [])]);
        return this.fetchHistory(p, signal);
    }
    /** One request, cut after 30 s. The body is read within that time too. */
    private async request(send: (cut: AbortSignal) => Promise<Response>, signal: AbortSignal): Promise<{ status: number; retry: number; text?: string }> {
        const deadline = new AbortController();
        const timer = this.later(() => deadline.abort(Error("no answer within 30 s")), 30000);
        try {
            const attempt = AbortSignal.any([signal, deadline.signal]);
            const response = await send(attempt);
            attempt.throwIfAborted();
            const text = response.ok ? await response.text() : undefined;
            attempt.throwIfAborted();
            const retry = response.headers.get("Retry-After") ?? "0", seconds = Number(retry);
            const wait = Number.isFinite(seconds) ? seconds * 1000 : Date.parse(retry) - this.clock.now();
            return { status: response.status, retry: Math.max(0, wait || 0), text };
        }
        finally {
            this.cancel(timer);
        }
    }
    private wait(ms: number, signal: AbortSignal) {
        return new Promise<void>((resolve, reject) => {
            const aborted = () => { this.cancel(id); reject(Error("closed")); };
            const id = this.later(() => { signal.removeEventListener("abort", aborted); resolve(); }, ms);
            signal.addEventListener("abort", aborted, { once: true });
            if (signal.aborted)
                aborted();
        });
    }
    private get(url: URL, signal: AbortSignal) {
        return this.request(cut => (this.options.fetch ?? fetch)(url.toString(), { signal: cut }), signal);
    }
    /** Rule 6: a 429 or any 5xx is retried, the socket kept, after
     * `Retry-After` plus full jitter; only a 4xx is an error. Each request
     * has a 30 s deadline; the waits between them do not count. */
    private async fetchHistory(p: Position | undefined, signal: AbortSignal): Promise<History> {
        for (let k = 0, times = 0;; k++) {
            signal.throwIfAborted();
            const url = new URL(this.options.history);
            if (p)
                url.searchParams.set("after", `${p.e}.${p.n}`);
            if (this.limit < HISTORY_PAGE)
                url.searchParams.set("limit", String(this.limit));
            const response = await this.get(url, signal);
            if (response.status < 300) {
                this.limit = Math.min(HISTORY_PAGE, this.limit * 2);
                return JSON.parse(response.text!) as History;
            }
            if (denied(response.status)) {
                if (++times === 2)
                    throw new SignedOut(`history answered ${response.status}`);
                await this.wait(confirm(this.random), signal);
                continue;
            }
            times = 0;
            if (response.status !== 429 && response.status < 500)
                throw Error(`history answered ${response.status}`);
            // A 503 is the room unavailable (a takeover), not a page too
            // big for the front: it keeps the page.
            if (response.status >= 500 && response.status !== 503)
                this.limit = Math.max(1, Math.floor(this.limit / 2));
            await this.wait(response.retry + backoff(k, this.random), signal);
        }
    }
}
