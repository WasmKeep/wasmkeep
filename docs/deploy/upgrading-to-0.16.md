# Upgrading to 0.16.0

This page is for an operator moving a cluster from 0.15.x. The previous
page is [upgrading to 0.15.0](upgrading-to-0.15.md).

Sections are added here as the features land: the rebuild order for the
scaling patterns, `check` after a restore, and `pool-total`.

## What 0.16.0 changes for an operator

## Rebuild order for the scaling patterns

From 0.16 the wires of aggregation trees (`wasmkeep-aggregate/v1/`) and
sharded maps (`wasmkeep-shard/v1/`) are frozen, so they no longer need to
be rebuilt together. Rebuild the node classes (`leaf`, `sum`, the shard
class, the directory) and the actors and fronts that call them with the
0.16 SDK in any order: a 0.15 node serves a 0.16 caller and a 0.16 node a
0.15 caller. Trees and maps built by the 0.11 to 0.15 SDKs are read as
they are; their tables do not change.

Once the callers are on 0.16, an add whose leaf is busy or full is tried
once on the next leaf.

## After a restore: `check`

## Pool limits for a whole cluster: `pool-total`

## Before you start

## Removed in 0.16
