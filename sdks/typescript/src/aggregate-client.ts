export { AggregateError } from "./aggregate-state";
import { call } from "./call";
import * as directory from "./directory-client";
import { point, lookup, type Map as DirectoryMap } from "./directory-state";
import { Writer, toBytes } from "./wire";
import {
    PREFIX, AggregateError, invalid, makeConfig, nameOk, seriesOk, amountOk, leafFor, parseIndex, leafAddress, rootAddress, directoryAddress, signedBits,
    decodeStats, decodeReadReply, decodeListReply, outcome, MAX_LEAVES, type Config, type ConfigOptions, type Stats, type Total,
} from "./aggregate-state";

/** Routing decides only how evenly the leaves are loaded, never what is
 * counted. Prefer a power of two. */
export type Route = { leaves: number } | { snapshot: DirectoryMap } | { directory: true };
export interface ClientOptions extends ConfigOptions {
    /** Default `{ leaves: 1 }`. `{ directory: true }` costs one lookup per add. */
    route?: Route;
}
/** A page of series, and whether another page exists. */
export interface Page {
    entries: [string, Total][];
    more: boolean;
}

/** Reaches one tree. Usable from a front and from an actor. */
export class Client {
    private readonly config: Config;
    private readonly route: Route;
    constructor(readonly tree: string, options: ClientOptions = {}) {
        const { route, ...config } = options;
        this.config = makeConfig(config);
        this.route = route ?? { leaves: 1 };
        if (!nameOk(tree, 48))
            invalid();
    }
    private attempt(address: string, op: string, body: Uint8Array): { body?: Uint8Array; error?: AggregateError; next: boolean } {
        return outcome(address, call(address, "POST", PREFIX + op, [], body));
    }
    private call(address: string, op: string, body: Uint8Array = new Uint8Array()): Uint8Array {
        const r = this.attempt(address, op, body);
        if (r.error)
            throw r.error;
        return r.body!;
    }
    /** The leaf `p` routes to, and where the next leaf's range starts in the
     * map the route reads (0 after the last entry). */
    leafAt(p: bigint): [string, bigint] {
        const route = this.route;
        let address: string, next = 0n;
        if ("leaves" in route)
            address = leafAddress(this.config, this.tree, leafFor(p, route.leaves));
        else {
            let e: { target: string; hi?: bigint };
            if ("snapshot" in route)
                try {
                    e = lookup(route.snapshot, p);
                }
                catch {
                    return invalid();
                }
            else
                // Any failure of the directory's lookup is a failed call, as in Rust.
                try {
                    e = new directory.Client(directoryAddress(this.config, this.tree)).lookup(p).entry;
                }
                catch (err) {
                    throw new AggregateError("call", err instanceof Error ? err.message : String(err));
                }
            address = e.target;
            next = e.hi ?? 0n;
        }
        // A snapshot must still name a leaf of this tree and these classes.
        const prefix = `${this.config.leafClass}/${this.tree}.`;
        if (!address.startsWith(prefix))
            invalid();
        parseIndex(address.slice(prefix.length), 0, MAX_LEAVES);
        return [address, next];
    }
    /** The leaf an add tries once after `first` did not run it: the next leaf
     * in the order of points, wrapping after the last; `undefined` when the
     * tree has one leaf. Any leaf is the right leaf (ADR 0047, section 6). */
    nextLeaf(p: bigint, first: string, nextPoint: bigint): string | undefined {
        const route = this.route;
        const next = "leaves" in route ? leafAddress(this.config, this.tree, (leafFor(p, route.leaves) + 1) % route.leaves) : this.leafAt(nextPoint)[0];
        return next === first ? undefined : next;
    }
    private addInner(key: string | Uint8Array, amounts: ReadonlyArray<readonly [string, bigint]>, durable: boolean): void {
        if (amounts.length === 0 || amounts.length > 64 || amounts.some(([s, v]) => !seriesOk(s) || typeof v !== "bigint" || !amountOk(v)))
            invalid();
        const p = point(key), [address, nextPoint] = this.leafAt(p), w = new Writer().u64(amounts.length);
        for (const [s, v] of amounts)
            w.bytes(toBytes(s)).u64(signedBits(v));
        const body = w.finish(), op = durable ? "add-durable" : "add";
        const first = this.attempt(address, op, body);
        if (!first.error)
            return;
        if (first.next) {
            // The leaf never ran the add: the next one gets it, once. A
            // failure to find that leaf leaves the first answer.
            let next: string | undefined;
            try {
                next = this.nextLeaf(p, address, nextPoint);
            }
            catch {
                next = undefined;
            }
            if (next !== undefined) {
                this.call(next, op, body);
                return;
            }
        }
        throw first.error;
    }
    /** Adds each `[series, amount]` once to the leaf `key` routes to. At most 64 amounts. */
    add(key: string | Uint8Array, amounts: ReadonlyArray<readonly [string, bigint]>): void { this.addInner(key, amounts, false); }
    /** Like `add`, answered once the bucket holds the add (and every earlier add of that leaf). */
    addDurable(key: string | Uint8Array, amounts: ReadonlyArray<readonly [string, bigint]>): void { this.addInner(key, amounts, true); }
    /** Grows the tree to `leaves` leaves (once, or to grow); a smaller count is a conflict. */
    setup(leaves: number): void {
        leafFor(0n, leaves);
        this.call(rootAddress(this.config, this.tree), "setup", new Writer().u64(leaves).finish());
    }
    /** The root's totals, as late as ADR 0047 section 7 says; `undefined` for a series never seen. */
    read(series: readonly string[]): (Total | undefined)[] {
        if (series.length > 1024 || series.some(s => !seriesOk(s)))
            invalid();
        const w = new Writer().u64(series.length);
        for (const s of series)
            w.bytes(toBytes(s));
        return decodeReadReply(this.call(rootAddress(this.config, this.tree), "read", w.finish()), series.length);
    }
    /** Series starting with `prefix`, in byte order, after `after`; at most `limit` (1 to 1,024). */
    list(prefix: string, after?: string, limit = 100): Page {
        if (toBytes(prefix).length > 128 || /[\x00-\x1f\x7f-\x9f]/.test(prefix) || (after !== undefined && !seriesOk(after)) || !Number.isInteger(limit) || limit < 1 || limit > 1024)
            invalid();
        const w = new Writer().bytes(toBytes(prefix)).bytes(toBytes(after ?? "")).u64(limit);
        return decodeListReply(this.call(rootAddress(this.config, this.tree), "list", w.finish()), limit);
    }
    /** The root's own counters (not collected from descendants). */
    stats(): Stats { return decodeStats(this.call(rootAddress(this.config, this.tree), "stats")); }
}
