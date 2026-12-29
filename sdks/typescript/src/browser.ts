/** Live data in a page, over a big room (ADR 0040). For a browser: no WASI, actor or Node import.
 *
 * - `live(url, load)`: something changed, load it again;
 * - `openRoom(url)`: the messages themselves, and `send`;
 * - `RoomClient` below both, with every callback.
 *
 * `url` is where the front serves the room: `/rooms/lobby` for `room.serve(req, { path: "/rooms/" })`. */
import { RoomClient, backoff, type ClientOptions, type Clock, type Position, type State } from "./room-client";
import type { History } from "./room-history";
export { RoomClient, SendError, pageWakes, type ClientOptions, type Position, type State } from "./room-client";

/** The three addresses of a room's front. */
export function addresses(url: string, base = location.href): Required<Pick<ClientOptions, "join" | "history">> & { publish: string } {
    const at = (op: string) => { const u = new URL(url.replace(/\/$/, "") + op, base); u.search = u.hash = ""; return u; };
    const join = at("/join");
    join.protocol = join.protocol === "https:" ? "wss:" : join.protocol === "http:" ? "ws:" : join.protocol;
    return { join: join.href, history: at("/history").href, publish: at("/publish").href };
}
/** The page's cookies go with each request, also where the front is another site that allows
 * this one (`origins`). At the front's own they do anyway. */
const asUser = (own?: typeof fetch) => ((url: string, init?: RequestInit) => (own ?? fetch)(url, { ...init, credentials: "include" })) as typeof fetch;
type Under = Pick<ClientOptions, "clock" | "random" | "socket" | "fetch" | "wakes" | "onState" | "onError">;
const plain: Clock = { now: Date.now, set: (fn, ms) => setTimeout(fn, ms), clear: id => clearTimeout(id as ReturnType<typeof setTimeout>) };

export interface LiveOptions extends Under {
    /** A page's own address, for one that has no `location`. */
    base?: string;
    /** The longest random wait (ms) before a change is loaded: 250. Every page that is open
     * hears of a change at once; give a room with thousands of them some seconds. */
    spread?: number;
}
export interface Live {
    /** Loads again now. */
    refresh(): void;
    close(): void;
    /** Goes on after `signed-out` or `ended`, once the user is signed in again. */
    connect(): void;
}
/** Calls `load` at the start and each time that something is published into the room: load what
 * you show again, from where it is kept. Changes that come while it runs are one more run after
 * it, never two at once. Also after messages were lost, or when the page was away for longer than
 * the room keeps them. A `load` that throws is tried again after a pause, which grows and which
 * changes do not cut short; `refresh` does.
 *
 * It also runs after each join, so twice at the start: a change just before may have been made and
 * not told, as when the actor's node died between the two. It stops when the page is signed out
 * (`onState`), until `connect()`.
 *
 * A `load` that never ends holds back every later one, after `connect()` too: give `signal` to
 * what it waits for (`fetch(url, { signal })`), so that it ends when the page is signed out. */
export function live(url: string, load: (signal: AbortSignal) => unknown, options: LiveOptions = {}): Live {
    const { base, spread = 250, onState, ...under } = options, clock = options.clock ?? plain, random = options.random ?? Math.random;
    let stop = new AbortController(), running = false, again: "" | "changed" | "asked" = "", failures = 0, timer: unknown;
    async function run() {
        clock.clear(timer);
        timer = undefined;
        if (stop.signal.aborted)
            return;
        if (running) {
            again = "asked";
            return;
        }
        running = true;
        again = "";
        const { signal } = stop;
        try {
            await load(signal);
            failures = 0;
        }
        catch (e) {
            if (!signal.aborted) {
                options.onError?.(e);
                later(backoff(failures++, random), true);
            }
        }
        running = false;
        if ((again as string) === "asked")
            void run();
        else if (again)
            later(random() * spread);
    }
    /** One run within `ms`: a later one is brought forward by an earlier, but for a pause. */
    function later(ms: number, pause = false) {
        if (stop.signal.aborted || (timer !== undefined && !pause))
            return;
        if (timer !== undefined)
            clock.clear(timer);
        timer = clock.set(() => void run(), ms);
    }
    const changed = () => { running ? again ||= "changed" : later(random() * spread); };
    const client = new RoomClient({ ...under, ...addresses(url, base), publish: undefined, fetch: asUser(under.fetch),
        onMessage: changed, onLost: changed, onReset: changed, onCaughtUp: changed,
        onState: state => {
            if (state === "signed-out" || state === "ended" || state === "closed")
                end();
            onState?.(state);
        } });
    const end = () => { stop.abort(); clock.clear(timer); timer = undefined; };
    void run();
    client.connect();
    return { refresh: () => { failures = 0; void run(); }, close: () => client.close(),
        connect: () => {
            if (stop.signal.aborted) {
                stop = new AbortController();
                failures = 0;
                void run();
            }
            client.connect();
        } };
}

export interface RoomMessage {
    /** The same for the same message, and different for each: a `key` for a list. */
    key: string;
    e: number;
    n: number;
    /** When it was published, ms since 1970 by the server. */
    at: number;
    id?: string;
    body: string;
}
export interface RoomView {
    /** Oldest first. A new array when it changes. */
    messages: readonly RoomMessage[];
    state: State;
}
export interface RoomOptions extends Under {
    base?: string;
    /** How many of the messages from before the join to show at first: 50, at most 256. */
    recent?: number;
    /** How many to keep: 500. The oldest go. */
    keep?: number;
}
/** A room that is open: what it shows, and `send`. Made for a page's own list, and for any
 * framework that reads a store: `subscribe` and `get`. */
export class OpenRoom {
    private client: RoomClient;
    private view: RoomView = { messages: [], state: "connecting" };
    private listeners = new Set<() => void>();
    private joined = false;
    private stop = new AbortController();
    /** The messages from before the join count up to here, if the room lost some meanwhile. */
    private older = Infinity;
    constructor(url: string, private options: RoomOptions = {}) {
        const { base, recent, keep, onState, ...under } = options, at = addresses(url, base);
        this.client = new RoomClient({ ...under, ...at, fetch: asUser(under.fetch),
            onMessage: (p, body, id, when = 0) => this.show([...this.view.messages, { key: `${p.e}.${p.n}`, ...p, at: when, id, body }]),
            onLost: (first, last) => {
                this.older = Math.min(this.older, first - 1);
                this.set({ messages: this.view.messages.filter(m => m.n < first || m.n > last) });
            },
            onReset: () => {
                this.older = 0;
                this.set({ messages: [] });
            },
            onState: state => {
                this.set({ state });
                onState?.(state);
            },
            onCaughtUp: last => {
                if (!this.joined)
                    void this.before(at.history, last);
                this.joined = true;
            } });
        this.client.connect();
    }
    get = () => this.view;
    /** Calls `changed` after each change, until the returned function is called. */
    subscribe = (changed: () => void) => {
        this.listeners.add(changed);
        return () => { this.listeners.delete(changed); };
    };
    /** See {@link RoomClient.send}. The message shows once the room has it. */
    send = (body: string, id?: string) => this.client.send(body, id);
    /** Ends it. What waits to be sent is given up. **Call it when another user signs in,** and
     * open a new one. */
    close = () => {
        this.stop.abort();
        this.client.close();
    };
    /** Joins again after `signed-out` or `ended`. */
    connect = () => {
        if (this.stop.signal.aborted)
            this.stop = new AbortController();
        this.client.connect();
    };
    private set(change: Partial<RoomView>) {
        this.view = { ...this.view, ...change };
        for (const changed of [...this.listeners])
            changed();
    }
    private show(messages: RoomMessage[]) {
        this.set({ messages: messages.slice(-(this.options.keep ?? 500)) });
    }
    /** The last messages from before the join. What fails here is told, and the page goes on
     * without them. */
    private async before(history: string, head: Position) {
        const recent = Math.min(256, this.options.recent ?? 50), { signal } = this.stop;
        // An edge that knew no head let the client fetch the messages itself: those are shown.
        const first = this.view.messages[0]?.n ?? Infinity, to = Math.min(head.n, first - 1);
        if (to <= head.n - recent || to === 0)
            return;
        try {
            const found: RoomMessage[] = [];
            for (let after = Math.max(0, head.n - recent), more = true; more;) {
                const url = new URL(history);
                url.searchParams.set("after", `${head.e}.${after}`);
                url.searchParams.set("limit", String(recent));
                const answer = await asUser(this.options.fetch)(url.href, { signal });
                if (!answer.ok)
                    throw Error(`history answered ${answer.status}`);
                const page = await answer.json() as History;
                for (const { position, at, id, body } of page.messages)
                    if (position.n <= to)
                        found.push({ key: `${position.e}.${position.n}`, ...position, at, id, body });
                const last = page.messages[page.messages.length - 1];
                more = page.more && !!last && last.position.n < to && last.position.n > after;
                after = last?.position.n ?? after;
            }
            // Those that came since the join are after all of these.
            const older = found.filter(m => m.n <= this.older);
            if (older.length)
                this.show([...older, ...this.view.messages]);
        }
        catch (e) {
            if (signal.aborted)
                this.joined = false;
            else
                this.options.onError?.(e);
        }
    }
}
/** Opens the room at `url` and shows its last messages. */
export function openRoom(url: string, options?: RoomOptions): OpenRoom {
    return new OpenRoom(url, options);
}
