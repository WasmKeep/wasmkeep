/** What a page sends into a room: in order, one at a time, and again under the same id
 * until the room has it. No browser global, and no WASI, actor, or Node import. */
import type { Position } from "./room-history";
/** A message as the front gets it. The room keeps one message for each id. */
export interface Outgoing {
    id: string;
    body: string;
}
/** A message that was not taken. `not-sent`: the room does not have it. `unknown`: a try
 * had no answer, and it may have it. */
export class SendError extends Error {
    constructor(readonly id: string, readonly outcome: "not-sent" | "unknown", why: string, readonly status?: number) {
        super(`message ${id}: ${why}`);
    }
}
/** What the front answered; `retry`: ms that it asks to wait. */
export interface Answer {
    status: number;
    retry: number;
    position?: Position;
}
export interface OutboxIo {
    /** Rejects without an answer. */
    post(message: Outgoing): Promise<Answer>;
    /** Calls `fn` later, and not at all after an end. */
    later(fn: () => void, ms: number): void;
    pause(tries: number): number;
    /** How long until a 401 is asked again. */
    confirm(): number;
    signedOut(): void;
}
interface Waiting extends Outgoing {
    tries: number;
    /** 401s in a row. */
    denied: number;
    /** A try had no answer that says what became of it. */
    unsure: boolean;
    /** What had arrived when it was first sent. */
    from: { n: number; bytes: number };
    settle(result: SendError | Position | undefined): void;
}
/** Messages that may wait. */
const WAITING = 256;
/** Tries while the room is there: about a minute. */
const TRIES = 8;
/** A room knows an id as long as it keeps the message: 2,000 messages, 8 MiB. This page may
 * be behind, so it stops at half of that. */
const KEPT = { messages: 1000, bytes: 4 * 1024 * 1024 };
export class Outbox {
    private queue: Waiting[] = [];
    /** The one on its way, or waiting for its next try. */
    private current?: Waiting;
    private there = false;
    /** The last number, and the bytes that came with all so far, never too few. */
    private seen = { n: 0, bytes: 0 };
    constructor(private io: OutboxIo) { }
    send(message: Outgoing): Promise<Position | undefined> {
        return new Promise((resolve, reject) => {
            if (this.queue.length >= WAITING)
                return reject(new SendError(message.id, "not-sent", `${WAITING} messages wait already`));
            this.queue.push({ ...message, tries: 0, denied: 0, unsure: false, from: { n: 0, bytes: 0 },
                settle: result => { result instanceof SendError ? reject(result) : resolve(result); } });
            this.next();
        });
    }
    /** The room is there, and the page has read all until `last`. */
    open(last?: Position) {
        this.there = true;
        if (last)
            this.seen.n = last.n;
        this.next();
    }
    /** The room is away. */
    pause() { this.there = false; }
    /** A message arrived. */
    arrived(p: Position, body: string, id?: string) {
        this.seen = { n: p.n, bytes: this.seen.bytes + 3 * body.length };
        const m = this.current;
        if (m && m.id === id)
            this.done(m, p);
    }
    /** The page was away for longer than the room keeps messages. */
    reset() {
        if (this.current)
            this.current.from = { n: -Infinity, bytes: 0 };
    }
    /** The end, by `status` if the front said so: nothing waits for the next one who signs in. */
    stop(status?: number) {
        this.there = false;
        const { current, queue } = this;
        this.current = undefined;
        this.queue = [];
        for (const m of queue) {
            const mine = m === current;
            const unsure = mine && (m.unsure || status === undefined && m.tries > 0);
            m.settle(new SendError(m.id, unsure ? "unknown" : "not-sent", "the client stopped", mine ? status : undefined));
        }
    }
    private done(m: Waiting, result: SendError | Position | undefined) {
        this.current = undefined;
        this.queue.shift();
        m.settle(result);
        // The app hears of this one before the next goes.
        void Promise.resolve().then(() => this.next());
    }
    private next() {
        if (this.current || !this.there || !this.queue.length)
            return;
        const m = this.current = this.queue[0];
        void this.attempt(m);
    }
    private fail(m: Waiting, why: string, status?: number) {
        this.done(m, new SendError(m.id, m.unsure ? "unknown" : "not-sent", why, status));
    }
    private async attempt(m: Waiting) {
        if (m.tries === 0)
            m.from = { ...this.seen };
        else if (this.seen.n - m.from.n >= KEPT.messages || this.seen.bytes - m.from.bytes >= KEPT.bytes)
            return this.fail(m, "the room may have forgotten its id: sent again it could be there twice");
        m.tries++;
        let answer: Answer | undefined;
        try {
            answer = await this.io.post({ id: m.id, body: m.body });
        }
        catch { /* no answer */ }
        // It arrived meanwhile, or the client stopped.
        if (this.current !== m)
            return;
        const status = answer?.status;
        if (answer && answer.status < 300)
            return this.done(m, answer.position);
        m.denied = status === 401 ? m.denied + 1 : 0;
        if (m.denied === 2)
            return this.io.signedOut();
        if (status === 401)
            return this.again(m, this.io.confirm());
        if (status !== undefined && status !== 429 && status < 500)
            return this.fail(m, `the front answered ${status}`, status);
        // Nobody ran what was held back by a rate limit.
        if (status !== 429)
            m.unsure = true;
        if (m.tries >= TRIES)
            return this.fail(m, `${TRIES} tries failed`, status);
        this.again(m, (answer?.retry ?? 0) + this.io.pause(m.tries - 1));
    }
    private again(m: Waiting, ms: number) {
        this.io.later(() => {
            if (this.current !== m)
                return;
            // The room went away: again from here once it is back.
            this.current = undefined;
            this.next();
        }, ms);
    }
}
