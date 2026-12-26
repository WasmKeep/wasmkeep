/** Sharding on a directory map (ADR 0049): `Admin`, `Operator`, and what they read. The
 * shards are a component of the release, `sharded-kv.wasm`, and its operator is
 * `map-operator.wasm`; a class of your own that keeps rows by a map is written in Rust. */
import { goneAll } from './gone';
export * from './shard-state';
export { defaultPolicy, policyCheck, policyShape, type Policy, type AutoStatus, type AutoState } from './shard-auto';
export { Admin, boundaryStep, type Status, type Summary, type SourceSummary, type ShardSize, type BoundaryStep } from './shard-client';
export { Operator, type OperatorAnswer, type Finding, type Clear } from './shard-operator';
/** Went in 0.22, as `kv.defineMapped`: deploy the release's `sharded-kv.wasm`, or write the
 * class in Rust. */
export const [init, admit, ranges, serving, onAlarm, drive, serveWith, serveKeeperWith, holdNames, heldIn, heldAnswer, decide, nextCounts, middleOf, decisionText, encodeShardView,
    corrupt, contains, check, refusal, shapeCuts, parseRole, newChange, nextAction, retry, pageGap, pageDecision, olderRound, u64s, one, askMoving, decodeAsk, encodePage, decodePage,
    encodeProgress, decodeProgress, walkCursor, parseCursor, encodeShardStatus, putOpen, encodeKeeperStatus]
    = goneAll('What a shard of a map in TypeScript was made of (`shard.init`, `shard.onAlarm` and others)', '0.22', "deploy the release's `sharded-kv.wasm`, or write the class with the Rust SDK");
/** Went in 0.22: `shard.Operator` calls the map's operator, which has them. */
export const [analyze, blocks, lineText, reportClean, decodeShardView, shardViewSize, repairPlan, repairRun, stepText, encodeStep, decodeStep, stepShard, NewerError, newerText]
    = goneAll('The check and repair of a map in TypeScript', '0.22', "deploy the release's `map-operator.wasm` and call `shard.Operator`");
