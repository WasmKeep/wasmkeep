import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { RoomClient, type Position, type SendError, type Socket } from "../src/room-client";

const settle = async () => { for (let i = 0; i < 60; i++) await Promise.resolve(); };

/** What the events of one scenario lead to, as client-vectors.txt writes it. */
async function run(events: string[]): Promise<string[]> {
    const out: string[] = [], say = (...words: unknown[]) => { out.push(`> ${words.filter(w => w !== undefined && w !== "").join(" ")}`); };
    let now = 0, next = 0, socket!: Socket, wake = () => { }, client: RoomClient | undefined;
    const timers = new Map<number, { at: number; fn: () => void }>();
    type Asked = { answer(r: Response): void; none(): void };
    const pages: Asked[] = [], posts: Asked[] = [];
    const options = {
        join: "wss://x/join", history: "https://x/history", publish: "https://x/publish", random: () => .5,
        clock: { now: () => now, set: (fn: () => void, ms: number) => { timers.set(++next, { at: now + ms, fn }); return next; }, clear: (id: unknown) => { timers.delete(id as number); } },
        wakes: (fn: () => void) => { wake = fn; return () => { wake = () => { }; }; },
        socket(url: string): Socket {
            const q = new URL(url).searchParams;
            say("join", q.get("e") ?? "", q.get("n") ?? "");
            return socket = { onopen: null, onmessage: null, onclose: null, onerror: null, close() { },
                send(s) { assert.equal(s, '{"t":"ping"}'); say("ping"); } };
        },
        fetch: ((url: string, init: RequestInit = {}) => new Promise<Response>((answer, reject) => {
            const asked = { answer, none: () => reject(Error("network")) };
            if (init.method === "POST") {
                const { id, body } = JSON.parse(String(init.body));
                say("post", id, body);
                return void posts.push(asked);
            }
            const q = new URL(url).searchParams, limit = q.get("limit");
            say("get", q.get("after") ?? "", limit ? `limit=${limit}` : "");
            pages.push(asked);
        })) as typeof fetch,
        onState: (s: string) => say(s),
        onMessage: (p: Position, body: string, id?: string) => say("message", p.e, p.n, body, id),
        onRepeat: (p: Position) => say("repeat", p.e, p.n),
        onLost: (first: number, last: number) => say("lost", first, last),
        onReset: (p: Position) => say("reset", p.e, p.n),
    };
    for (const event of events) {
        out.push(event);
        const [what, ...rest] = event.split(" "), [a, b] = rest.map(Number), text = event.slice(what.length + 1);
        if (event.startsWith("{")) socket.onmessage?.({ data: event });
        else if (what === "start") {
            client ??= new RoomClient({ ...options, last: rest.length ? { e: a, n: b } : undefined });
            client.connect();
        }
        else if (what === "open") socket.onopen?.();
        else if (what === "close") socket.onclose?.({ code: a });
        else if (what === "refused") { socket.onerror?.(); socket.onclose?.({ code: 1006 }); }
        else if (what === "page") pages.shift()!.answer(new Response(text));
        else if (what === "status") pages.shift()!.answer(new Response(null, { status: a }));
        else if (what === "wake") wake();
        else if (what === "send") client!.send(rest.slice(1).join(" "), rest[0]).then(p => say("sent", rest[0], p?.e, p?.n), (e: SendError) => say("failed", e.id, e.outcome));
        else if (what === "took") posts.shift()!.answer(new Response(JSON.stringify({ e: a, n: b })));
        else if (what === "publish") text === "none" ? posts.shift()!.none() : posts.shift()!.answer(new Response(null, { status: a }));
        else if (what === "stop") client!.close();
        else if (what === "wait") {
            for (const end = now + a;;) {
                const due = [...timers].filter(([, t]) => t.at <= end).sort((x, y) => x[1].at - y[1].at)[0];
                now = due ? due[1].at : end;
                if (!due) break;
                timers.delete(due[0]);
                due[1].fn();
                await settle();
            }
        }
        else throw Error(`unknown event: ${event}`);
        await settle();
    }
    return out;
}
const file = readFileSync("../../crates/wasmkeep-sdk/src/broadcast/client-vectors.txt", "utf8");
const scenarios = file.split("\n\n").map(s => ({ name: s.split("\n").filter(l => l.startsWith("#")).map(l => l.slice(2)).join(" "), lines: s.split("\n").filter(l => l && !l.startsWith("#")) })).filter(s => s.lines.length);
test("the vectors are all there", () => { assert.equal(scenarios.length, 18); });
for (const { name, lines } of scenarios)
    test(`client vectors: ${name}`, async () => {
        assert.deepEqual(await run(lines.filter(l => !l.startsWith("> "))), lines);
    });
