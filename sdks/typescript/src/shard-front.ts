// What a front has of ./shard.ts: all but what a shard and its keeper run.
export * from "./shard-state";
export { defaultPolicy, policyCheck, policyShape, type Policy, type AutoStatus, type AutoState } from "./shard-auto";
export { Admin, boundaryStep, type Status, type Summary, type SourceSummary, type ShardSize, type Report, type BoundaryStep } from "./shard-client";
export { blocks, lineText, reportClean, type Line, type ShardView, type RangeView, type ChangeView } from "./shard-restore";
export { Operator, type OperatorAnswer, type Finding, type Clear } from "./shard-operator";
export { NewerError, newerText, NEWER_KEYS, type Newer, type NewerKey } from "./shard-newer";
export { type AsideHow } from "./shard-aside";
