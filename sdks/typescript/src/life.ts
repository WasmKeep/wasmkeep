/** Counters that a restore does not take back. `wasmkeep actor restore` takes an
 * actor's counters back with its rows, and numbers that it gave since are with
 * somebody already. The host tells an actor its incarnation, another one after each
 * restore: a counter that finds itself in another than the one that is stored goes
 * past the clock, once. The Rust SDK's `life` module is this one's counterpart, over
 * the same table. */
import type { Value } from "wasmkeep:actor/types@0.2.0";
import { ensure, type Sql } from "./schema";
import { LIFE } from "./forms";

/** The value of `env` that names an actor's incarnation. */
export const INCARNATION = "WASMKEEP_HOST_INCARNATION";
const text = (val: string): Value => ({ tag: "text", val });

/** Creates the table. Call it from `init`; `countsOn` belongs before a number is
 * given, since `init` does not run after a restore. */
export function init(db: Sql): void {
    ensure(db, LIFE);
    for (const t of LIFE.tables)
        db.exec(t.ddl, []);
}
/** Whether the rows are those of `stored`, and this actor is `own`. With nothing
 * stored it was never here with this rule: `.0` was never put back. */
export function putBack(stored: string | undefined, own: string): boolean {
    return stored === undefined ? !own.endsWith(".0") : stored !== own;
}
/** Before a number of `pattern` is given: `raise` takes its counter to the clock at
 * least, in microseconds, if the actor was put back. The counter first, then whose it
 * is: cut off between the two, it is done again. Nothing is remembered outside the
 * database, which the app can roll back. `own` is not known on a node before 0.19. */
export function countsOn(db: Sql, pattern: string, own: string | undefined, nowMs: number, raise: (clock: bigint) => void): void {
    if (own === undefined)
        return;
    const stored = storedFor(db, pattern);
    if (stored === own)
        return;
    if (putBack(stored, own))
        raise(BigInt(Math.floor(nowMs)) * 1000n);
    isOf(db, pattern, own);
}
/** Whose `pattern`'s rows are. */
export function storedFor(db: Sql, pattern: string): string | undefined {
    const row = db.query("SELECT own FROM wasmkeep_life WHERE pattern = ?1", [text(pattern)])[0]?.[0];
    return row?.tag === "text" ? row.val : undefined;
}
/** They are `own`'s from now on. */
export function isOf(db: Sql, pattern: string, own: string): void {
    db.exec("INSERT OR REPLACE INTO wasmkeep_life (pattern, own) VALUES (?1, ?2)", [text(pattern), text(own)]);
}
