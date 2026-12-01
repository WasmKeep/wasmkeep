export { AggregateError } from "./aggregate-state";
import { call } from "./call";
import * as directory from "./directory-client";
import { DirectoryError, point, lookup, type Map as DirectoryMap } from "./directory-state";
import { Reader, Writer, toBytes } from "./wire";
import {
    PREFIX, AggregateError, invalid, makeConfig, nameOk, seriesOk, amountOk, leafFor, parseIndex, leafAddress, rootAddress, directoryAddress, signedBits,
    number, text, end, readTotal, decodeStats, MAX_LEAVES, type Config, type ConfigOptions, type Stats, type Total,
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
    private call(address: string, op: string, body: Uint8Array = new Uint8Array()): Uint8Array {
        const result = call(address, "POST", PREFIX + op, [], body);
        if ("error" in result)
            throw new AggregateError("call", result.error);
        const { status, body: reply } = result.reply;
        switch (status) {
            case 200:
            case 204: return reply;
            case 400: return invalid();
            case 403: throw new AggregateError("forbidden");
            case 409: throw new AggregateError("conflict");
            case 503: throw new AggregateError("full");
            default: throw new AggregateError("call", `aggregate answered ${status}: ${new TextDecoder().decode(reply)}`);
        }
    }
    private target(key: string | Uint8Array): string {
        const p = point(key), route = this.route;
        let address: string;
        try {
            if ("leaves" in route)
                address = leafAddress(this.config, this.tree, leafFor(p, route.leaves));
            else if ("snapshot" in route)
                address = lookup(route.snapshot, p).target;
            else
                address = new directory.Client(directoryAddress(this.config, this.tree)).lookup(p).entry.target;
        }
        catch (e) {
            if (e instanceof DirectoryError && e.status !== 400)
                throw new AggregateError("call", e.message);
            throw e instanceof AggregateError ? e : new AggregateError("invalid");
        }
        // A snapshot must still name a leaf of this tree and these classes.
        const prefix = `${this.config.leafClass}/${this.tree}.`;
        if (!address.startsWith(prefix))
            invalid();
        parseIndex(address.slice(prefix.length), 0, MAX_LEAVES);
        return address;
    }
    private addInner(key: string | Uint8Array, amounts: ReadonlyArray<readonly [string, bigint]>, durable: boolean): void {
        if (amounts.length === 0 || amounts.length > 64 || amounts.some(([s, v]) => !seriesOk(s) || typeof v !== "bigint" || !amountOk(v)))
            invalid();
        const address = this.target(key), w = new Writer().u64(amounts.length);
        for (const [s, v] of amounts)
            w.bytes(toBytes(s)).u64(signedBits(v));
        this.call(address, durable ? "add-durable" : "add", w.finish());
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
        const r = new Reader(this.call(rootAddress(this.config, this.tree), "read", w.finish()));
        const out = series.map((): Total | undefined => {
            const present = number(r);
            if (present > 1n)
                invalid();
            return present === 0n ? undefined : readTotal(r);
        });
        end(r);
        return out;
    }
    /** Series starting with `prefix`, in byte order, after `after`; at most `limit` (1 to 1,024). */
    list(prefix: string, after?: string, limit = 100): Page {
        if (toBytes(prefix).length > 128 || /[\x00-\x1f\x7f-\x9f]/.test(prefix) || (after !== undefined && !seriesOk(after)) || !Number.isInteger(limit) || limit < 1 || limit > 1024)
            invalid();
        const w = new Writer().bytes(toBytes(prefix)).bytes(toBytes(after ?? "")).u64(limit);
        const r = new Reader(this.call(rootAddress(this.config, this.tree), "list", w.finish()));
        const more = number(r);
        if (more > 1n)
            invalid();
        const n = number(r);
        if (n > BigInt(limit))
            invalid();
        const entries: [string, Total][] = [];
        for (let i = 0n; i < n; i++)
            entries.push([text(r), readTotal(r)]);
        end(r);
        return { entries, more: more === 1n };
    }
    /** The root's own counters (not collected from descendants). */
    stats(): Stats { return decodeStats(this.call(rootAddress(this.config, this.tree), "stats")); }
}
