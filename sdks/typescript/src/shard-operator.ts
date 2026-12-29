/** The operator of a sharded map (`map-operator.wasm` of a release): checks and
 * repairs it after a restore. The calls and the answer are `operator-vectors.txt`. */
import { callKnown } from './call';
import { answerError } from './shard-client';
import { Names, ShardError, invalid } from './shard-state';
import { Reader, Writer, lossy, toBytes, toU64 } from './wire';
const PREFIX = '/wasmkeep-map-operator/v1/';

/** A line of a report. Its first word says of which kind it is. */
export interface Finding {
    text: string;
    /** Whether the map is not clean because of it. */
    blocks: boolean;
}
/** What the operator answers. */
export interface OperatorAnswer {
    /** Nothing is left to do, but to lift the hold. Never with rows in `newer`. */
    clean: boolean;
    lines: Finding[];
    /** What to do next, in words. The calls that it names are Rust's
     * (`Admin::repair(5)` is `operator.repair(5n)`). */
    advice: string[];
    /** `repair` stopped, and did nothing more: rows that the map leaves behind, one
     * text for a range. Export and compare them, then call it with `accept`. */
    newer: string[];
    /** Exactly those rows, as `repair` takes them. */
    accept: Uint8Array;
    /** Not empty: `repair` has more to do than one call has time for. */
    again: Uint8Array;
    /** What it waits for then. */
    waits: string;
}
/** How a range that was set aside is cleared: served again by its shard, or its rows
 * deleted, at most `rows`, as read from its incarnation `of`. */
export type Clear = { kind: 'reopen' } | { kind: 'drop'; rows: bigint; of: string };

/** The body of a call; for the tests of the shared vectors. */
export function encodeAsk(names: Names, more: (w: Writer) => void = () => { }): Uint8Array {
    const w = new Writer();
    for (const name of [names.className, names.map, names.directoryClass])
        w.bytes(toBytes(name));
    more(w);
    return w.finish();
}
export const checkAsk = (highest: bigint | undefined) => (w: Writer): void => { w.u64(highest === undefined ? 0n : highest + 1n); };
export const repairAsk = (highest: bigint, accept: Uint8Array, again: Uint8Array) => (w: Writer): void => { w.u64(highest).bytes(accept).bytes(again); };
export const clearAsk = (highest: bigint, shard: bigint, lo: bigint, how: Clear) => (w: Writer): void => {
    w.u64(highest).u64(shard).u64(lo).u64(how.kind === 'drop' ? 1 : 0);
    if (how.kind === 'drop')
        w.u64(how.rows).bytes(toBytes(how.of));
};
export function decodeAnswer(body: Uint8Array): OperatorAnswer {
    const r = new Reader(body), num = () => r.u64() ?? invalid(), bytes = () => r.bytes() ?? invalid(), text = () => new TextDecoder('utf-8', { ignoreBOM: true }).decode(bytes());
    const clean = num() === 1n, lines: Finding[] = [];
    for (let n = num(); n > 0n; n--) {
        const blocks = num() === 1n;
        lines.push({ blocks, text: text() });
    }
    const texts = () => { const all: string[] = []; for (let n = num(); n > 0n; n--)
        all.push(text()); return all; };
    return { clean, lines, advice: texts(), newer: texts(), accept: bytes(), again: bytes(), waits: text() };
}
/** What a call to an operator that is not there says. */
export const noOperator = (names: Names): string => `the map ${names.map} has no operator, which checks and repairs it after a restore: deploy map-operator.wasm of the release as class operator`;

/** Calls the operator of a map. Expose it only behind the app's own access rule. */
export class Operator {
    private names: Names;
    /** Of the map `map` of the shard class `cls`. */
    constructor(cls: string, map: string) { this.names = new Names(cls, map); }
    /** The class of the map's directory, `directory` if nothing is said. */
    withDirectoryClass(cls: string): this { this.names = this.names.withDirectoryClass(cls); return this; }
    private send(op: string, more: (w: Writer) => void): OperatorAnswer {
        this.names.validate();
        const to = this.names.operator(), r = callKnown(to, 'POST', PREFIX + op, [], encodeAsk(this.names, more));
        if ('error' in r) {
            if (r.error.startsWith('invalid address'))
                throw new ShardError('refused', noOperator(this.names));
            throw new ShardError('call', r.error);
        }
        if (r.reply.status === 503)
            throw new ShardError('not-built', lossy(r.reply.body));
        if (r.reply.status !== 200)
            throw answerError(r.reply.status, r.reply.body);
        return decodeAnswer(r.reply.body);
    }
    /** Reads every part of the map, and says what is wrong and what to do about it:
     * after a restore, with the map held. `highest` is the highest shard number that
     * `wasmkeep actor list --map` prints; without it the answer is never clean.
     * Changes nothing. */
    check(highest?: bigint): OperatorAnswer {
        return this.send('check', checkAsk(highest === undefined ? undefined : toU64(highest)));
    }
    /** Repairs a held map, until it is clean or what is left is yours.
     *
     * If it stops with rows in `newer`, it has changed nothing more: export those
     * shards, compare, and call it with `accept`. It goes on only if they are still
     * exactly those rows. A call takes up to 20 s: if `again` is not empty, call it
     * with that, and with the same `accept`, in another event. After an error, keep the
     * map held and call it again. */
    repair(highest: bigint, accept: Uint8Array = new Uint8Array(), again: Uint8Array = new Uint8Array()): OperatorAnswer {
        return this.send('repair', repairAsk(toU64(highest), accept, again));
    }
    /** Clears a range that a repair set aside, as the advice writes it out. Answers
     * what a check says then. */
    clearAside(highest: bigint, shard: bigint, lo: bigint, how: Clear): OperatorAnswer {
        return this.send('clear-aside', clearAsk(toU64(highest), toU64(shard), toU64(lo), how));
    }
}
