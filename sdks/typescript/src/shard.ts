/** Sharding on a directory map (ADR 0049): `Admin`, and what it reads. The
 * server side (a shard class) is deprecated in 0.20 and goes in 0.21: deploy the
 * release's `sharded-kv.wasm`. */
import * as storage from 'wasmkeep:actor/storage@0.2.0';
import * as alarms from 'wasmkeep:actor/alarms@0.2.0';
import { selfAddress } from 'wasmkeep:actor/actors@0.2.0';
import * as wkEnv from 'wasmkeep:actor/env@0.2.0';
import { getRandomBytes } from 'wasi:random/random@0.2.12';
import type { Value as WitValue } from 'wasmkeep:actor/types@0.2.0';
import { call } from './call';
import { Client as Directory } from './directory-client';
import { PREFIX, ShardError, defaultConfig, type Config } from './shard-state';
import { initWith, admitIn, rangesIn, servingIn, type Value, type Env, type Dir, type Store } from './shard-node';
import { drive, serveWith } from './shard-change';
import { serveKeeperWith } from './shard-keeper';
export * from './shard-state';
export { defaultPolicy, policyCheck, policyShape, decide, nextCounts, middleOf, decisionText, type Policy, type AutoStatus, type AutoState, type Sized, type PairCount, type Decision } from './shard-auto';
export { Admin, boundaryStep, type Status, type Summary, type SourceSummary, type ShardSize, type Report, type BoundaryStep } from './shard-client';
export { analyze, blocks, lineText, reportClean, encodeShardView, decodeShardView, shardViewSize, type Line, type ShardView, type RangeView, type ChangeView } from './shard-restore';
export { HOLD_VAR, HOLD_RECHECK_MS, holdNames, heldIn, heldAnswer } from './shard-node';
export { Operator, type OperatorAnswer, type Finding, type Clear } from './shard-operator';
export { NewerError, newerText, NEWER_KEYS, type Newer, type NewerKey } from './shard-newer';
export { type AsideHow } from './shard-aside';
export { repairPlan, repairRun, stepText, encodeStep, decodeStep, stepShard, type RepairStep, type Adopt, type RepairIo } from './shard-repair';
/** @deprecated As `init`. */
export * as node from './shard-node';
/** @deprecated As `init`. */
export { drive, serveWith, serveKeeperWith };
export type { Env, Db, Dir, Store, Me } from './shard-node';
function lower(v: Value): WitValue { return v === null ? { tag: 'null' } : typeof v === 'bigint' ? { tag: 'integer', val: v > 0x7fffffffffffffffn ? 0x7fffffffffffffffn : v } : typeof v === 'string' ? { tag: 'text', val: v } : { tag: 'blob', val: v }; }
function lift(v: WitValue): Value { if (v.tag === 'null')
    return null; if (v.tag === 'real')
    throw new ShardError('storage', 'invalid shard state'); return v.val; }
function sql<T>(f: () => T): T { try {
    return f();
}
catch (e) {
    const p = (e as {
        payload?: {
            message?: string;
        };
    }).payload;
    throw new ShardError('storage', p?.message ?? String(e));
} }
export const host: Env = {
    exec: (s, p = []) => sql(() => storage.exec(s, p.map(lower))), execDurable: (s, p = []) => sql(() => storage.execDurable(s, p.map(lower))),
    query: (s, p = []) => sql(() => storage.query(s, p.map(lower)).values.map(r => r.map(lift))), flush: () => sql(() => storage.flush()),
    nowMs: () => BigInt(Date.now()), random: () => getRandomBytes(16n), alarm: () => alarms.getAlarm() ?? undefined,
    setAlarm: at => { if (at === undefined)
        alarms.clearAlarm();
    else
        alarms.setAlarm(at); }, me: selfAddress,
    call: (to, op, body) => { const a = call(to, 'POST', PREFIX + op, [], body); if ('error' in a)
        throw new ShardError('call', a.error); return a.reply; },
    // `none` is `null` on QuickJS: keep `undefined` on either engine.
    var: name => wkEnv.get(name) ?? undefined,
};
export const hostDir: Dir = { create: (a, t) => new Directory(a).create(t), entries: a => new Directory(a).entries(), change: (a, c) => new Directory(a).change(c) };
/** @deprecated A shard class of your own goes in 0.21, as `kv.defineMapped`:
 * deploy the release's `sharded-kv.wasm`, or write the class with the Rust SDK. */
export function init(): void { initWith(host); }
/** @deprecated As `init`. */
export function admit(point: bigint) { return admitIn(host, point); }
/** @deprecated As `init`. */
export function ranges() { return rangesIn(host); }
/** @deprecated As `init`. */
export function serving() { return servingIn(host); }
/** Return the requested next alarm; combine it with your application's uses.
 * @deprecated As `init`. */
export function onAlarm(store: Store, config: Config = defaultConfig): bigint | undefined { return drive(host, store, config); }
