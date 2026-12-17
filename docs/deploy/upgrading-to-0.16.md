# Upgrading to 0.16.0

This page is for an operator moving a cluster from 0.15.x. The previous
page is [upgrading to 0.15.0](upgrading-to-0.15.md).

Sections are added here as the features land: the rebuild order for the
scaling patterns, `check` after a restore, `pool-total` and a binding's
`allow-connection`.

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

**From 0.16.1, aggregation trees always make progress**
([#728](https://github.com/WasmKeep/wasmkeep/issues/728), ADR 0047's
[second amendment of 2026-12-17](../adr/0047-aggregation-trees-on-the-directory.md#second-amendment-of-2026-12-17-a-tree-always-makes-progress)).
A 0.16.1 node seals at most 128 series into a batch, taking its series in
turn, and sends one new batch per call; the wire does not change.

- **Rebuild the `sum` class first**, then the `leaf` class (or both
  together). A 0.16.0 TypeScript root applies a 0.16.1 leaf's batch of
  128 new series in about 30 ms on a fast machine and 41 to 55 ms on a
  slower one, and the batches a later call repeats cost it more: it can
  pass its CPU budget and stop applying until the `sum` class is
  rebuilt. That is never worse than before the upgrade (a tree all on
  0.16.0 at the same load already stops, #728), and it ends once the
  `sum` class is rebuilt. Nothing is lost meanwhile; the node logs CPU-budget traps
  (`wasmkeep_cpu_budget_exceeded_total`) and each leaf logs, once a
  minute, that its parent has stopped confirming. A Rust root takes
  either.
- Batches a 0.16.0 leaf sealed (up to 1,024 series) stay as they are: a
  tree that had already stopped applying drains with the nodes'
  `--cpu-budget-ms` (node-wide) raised to about 1,000 until it has
  caught up.
- **Rolling back:** a 0.16.1 node keeps more in its meta row than a 0.15
  SDK reads. Once 0.16.1 has run, roll the `leaf` and `sum` classes
  back to 0.16.0 only.

## After a restore: `check`

An app with a sharded map (`kv::Client::on_map`) can now be restored. After
`wasmkeep backup restore`, or `wasmkeep actor restore` of one of its shards,
run `check` before the app takes requests again: deploy the shard class
with `WASMKEEP_SHARD_HOLD` naming the map, count its shards with
`wasmkeep actor list TENANT/APP CLASS --map MAP`, call
`Admin::check(Some(highest))` (`admin.check(highest)` in TypeScript),
`Admin::repair(highest)` if it is not clean, and deploy without the hold
once the report is clean
([back up and restore](backup-and-restore.md#a-sharded-key-value-store-hold-then-check)).
The shard class and the app that calls `check` need the 0.16 SDK: a 0.15
shard has no `inspect`, and `check` reports it as silent. While a move
that `repair` started runs, its source holds a change of the kind `move`,
which an SDK before 0.16 reads as a corrupt row: let it end before rolling
the class back to 0.15. From 0.16 a shard's request numbers start past the clock, so
that a shard put back by a restore asks the keeper past what it saw.

## Pool limits for a whole cluster: `pool-total`

A binding may now state `pool-total`, the most connections all the nodes
of the app hold for it together, so adding a node no longer adds
connections at the database
([connections](../connections.md#a-limit-for-the-whole-cluster-pool-total),
ADR 0055). It is a new connection key: a node of 0.15 refuses a manifest
with it. So a deploy with `pool-total` is refused until every node runs
0.16 and `wasmkeep cluster upgrade finalize` has raised the app's floor to
0.16. The refusal names the 0.15 node, or the floor. Before the finalize
no node writes a claim, and every pool is sized per node as in 0.15.

Once it is deployed, each node's calls on the binding answer
`unavailable("no pool share")` for the few seconds after it starts, until
its claim is confirmed. Size the database's limit at the total plus one
node's ceiling, and keep the total at or above the nodes the cluster may
grow to. Removing `pool-total` in a later deploy goes back to `pool` per
node from the first node that loads it.

Without `pool-total` nothing changes, except one thing that applies to
every binding: a URL rotation no longer doubles a binding's connections.
The old and the new pool share the one `pool` (#595).

## Where a binding's credentials may go: `allow-connection`

A binding may now list the addresses and ranges it may connect to
(`allow-connection = ["10.0.1.0/24", "10.0.2.7:26379"]`), checked as well
as the node's `--allow-connection`, never instead
([connections](../connections.md#where-a-bindings-credentials-may-go-allow-connection)).
It is a new connection key: a node of 0.15 refuses a manifest with it.
So a deploy with `allow-connection` is refused until every node runs
0.16 and `wasmkeep cluster upgrade finalize` has raised the app's floor
to 0.16; the refusal names the 0.15 node, or the floor.

When adding it, list every server the binding reaches: the URL's hosts,
and for Redis the Sentinels as well as the servers they may name, or
every node of the cluster. An address left out answers `not-allowed`
naming the binding and `allow-connection`. Without the key nothing
changes.

## Connector refusals

- A Redis binding now answers `not-allowed` to `MIGRATE` and `SENTINEL`
  in every mode (before, outside cluster mode, `MIGRATE` was sent). An
  app that moved keys between servers with `MIGRATE` must do it outside
  the binding.
- Redis: scripts and functions are refused with `not-allowed` unless the
  binding's Redis user cannot run `MIGRATE` and `CLUSTER MEET`. An app
  that uses scripts needs `ACL SETUSER <user> -migrate -cluster|meet` on
  the server before upgrading; on the `default` user, scripts stop at
  the call. Narrow the user with these two rules rather than
  `-@dangerous`, which also takes `ROLE` from a sentinel binding
  ([scripts need a narrowed Redis user](../connect-redis.md#scripts-need-a-narrowed-redis-user)).
- A NATS binding's `server` and `jetstream` errors carry the node's text,
  not the server's: match on the error's kind and on `err_code`, never on
  the description.
- A binding whose circuit breaker is open now answers
  `unavailable("breaker open")`, no longer `unavailable("pool busy")`, so
  a log tells a server that is down from a pool that is full. Both are
  `unavailable` and safe to retry; code that matched the text `pool busy`
  to spot a down server matches `breaker open` now.

## Ended actors with long names

An actor whose name is too long to sit in a bucket key as it is (over
200 bytes once escaped) is now removed once it has ended, as any other
(ADR 0054, amendment 18): the node that ends it writes the name into its
`ended/` entry. Nothing to do and nothing gated: a 0.15 node beside it
never reads an entry's body. Such an actor that ended before the
upgrade, or whose entry `cluster records backfill` wrote, keeps its
record until it is woken and ends again on 0.16; the backfill now leaves
those records and counts them as "named by a hash".

`--ended-record-age-ms-for-tests`, a hidden option, now refuses less than
40 s.

## Deleted actors that kept their record

On 0.15, a few deleted actors (a fraction of a percent of deletes)
never got their `ended/` entry, so their record and their two history
objects were never removed: in a class with
`expire-after-idle`, until the collecting node restarted; in a class
without one, for good (#718). No data is lost and no generation is
reused; each such actor only costs a record and two small objects. 0.16
writes the entry in both cases (ADR 0054, amendment 24), and logs at
INFO when it does. Actors that ended this way before the upgrade, in a
class without an idle limit, still have no entry: write them with the
backfill (see
[Removing the records of actors that ended before 0.15](../cluster-operations.md#removing-the-records-of-actors-that-ended-before-015)):

```bash
wasmkeep cluster records backfill --bucket s3://my-bucket --app acme/shop        # counts, writes nothing
wasmkeep cluster records backfill --bucket s3://my-bucket --app acme/shop --yes
```

It writes an entry only for a record not written for a day (its
`--age-secs`): run it again later for actors deleted shortly before the
upgrade. In a class with an
idle limit, the next idle-expiry visit by a 0.16 node writes the entry
too.

## Before you start

## Removed in 0.16
