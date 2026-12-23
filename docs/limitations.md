# Current limits and compatibility

This page summarizes the **0.17** releases, up to the latest patch. Follow the linked operating procedures and
the target release's [upgrade guide](deploy/upgrading-to-0.17.md) before changing
a deployment. The [changelog](../CHANGELOG.md) records released changes;
the [roadmap](../ROADMAP.md) tracks work still to do.

WasmKeep remains pre-alpha. Use it for evaluation and staging with code you
trust; it does not yet promise production readiness or isolation against a
determined hostile tenant. See the [security model](security.md).

| Area | Status in 0.17 | Limit and operating guidance | Follow-up |
| --- | --- | --- | --- |
| Restoring one shard of a sharded map | Can lose acknowledged writes in 0.17 and in 0.18.0; fixes planned for a later release | There are five known ways, and `check` does not see all of them. One rule avoids them: hold the map, wait 30 s, restore, run `check` and `repair`, and lift the hold only once `check` is clean. **Restore to a moment when no split or merge was running,** 30 s away from any begin or end in the keeper's `status`: the hold alone does not cover #920 and #932. The lost rows stay in a shard's history. | [Backup and restore](deploy/backup-and-restore.md#a-sharded-key-value-store-hold-then-check), [#835](https://github.com/WasmKeep/wasmkeep/issues/835), [#836](https://github.com/WasmKeep/wasmkeep/issues/836), [#919](https://github.com/WasmKeep/wasmkeep/issues/919), [#920](https://github.com/WasmKeep/wasmkeep/issues/920), [#922](https://github.com/WasmKeep/wasmkeep/issues/922), [#930](https://github.com/WasmKeep/wasmkeep/issues/930), [#932](https://github.com/WasmKeep/wasmkeep/issues/932) |
| Moves by load | Available, off by default | `--rebalance-by-load` opts in. Eligibility, rest times and socket budgets constrain moves. Keep the default until cumulative live-move budget coverage and the required multi-release acceptance cells pass. | [Operating guide](cluster-operations.md), [#799](https://github.com/WasmKeep/wasmkeep/issues/799) |
| Automatic resharding | Opt-in; sharded maps remain preview | A Rust keeper can split and merge ranges by size after `Admin::auto`; `auto_off` disables the policy. Upgrade all shards as directed before resharding, and retain the restore procedure above. | [0.17 upgrade guide](deploy/upgrading-to-0.17.md#sharded-maps), [sharded-map pattern](kv-and-queues.md#a-store-on-a-map-preview) |
| One actor's throughput | One serialized event stream | Adding nodes does not parallelize one actor's database. A strict shard waits for its durable bucket write before the next event; reads can queue behind it. Measure bucket latency and partition work across actors where the application permits. | [Hot-actor design](designing-for-hot-actors.md), [#816](https://github.com/WasmKeep/wasmkeep/issues/816) |
| Local actor replicas | Removed actors have a reclaimer; live copies can remain after moves or hibernation | There is no general bounded eviction policy for still-existing actors. Monitor disk usage; age or ownership elsewhere alone does not establish that a copy is safe to delete. | [#484](https://github.com/WasmKeep/wasmkeep/issues/484) |
| Witness storage | Sweeps require evidence that held bytes are covered | Some tenures remain when later compaction removed the segment needed to prove coverage. A shorter retention age alone cannot solve this; restore lineage and accepted loss also matter. | [Cluster operations](cluster-operations.md), [#622](https://github.com/WasmKeep/wasmkeep/issues/622) |
| Aborting a restore in place | **Loses the app's files,** 0.6.0 to 0.17.6 | After `backup restore --in-place`, `--abort` gives the app back without any of its files, and its nodes later delete them. Finish the restore and restore its undo run instead. If you have aborted one, stop the app's nodes: the files can still be brought back. | [#961](https://github.com/WasmKeep/wasmkeep/issues/961), [recovery by phase](deploy/backup-and-restore.md#recovery-by-phase) |
| Files in a backup | `backup verify` checks that each is there, with its size | It does not read their content, so it passes a damaged file of the same size. `backup restore` finds it, and refuses it, only as it copies it. 0.18 reads them. | [Files and assets](deploy/backup-and-restore.md#files-and-assets) |
| SQL time limits | Every version, 0.18 included | The SQL CPU budget and the event's wall clock stop a statement between rows and where a loop turns. **Neither bounds the computation of a single row,** which can go on for hours and holds a thread of the node, its actor and a drain of the node meanwhile. Do not rely on them against code you do not trust. | [Security](security.md) |
| WASI 0.3 | Experimental, explicit opt-in | The host still discards the instance after each event. The pending-work optimization is not part of 0.17. | [WASI 0.3 guide](wasi-0-3.md), [#615](https://github.com/WasmKeep/wasmkeep/issues/615) |
| Persistent SDK pattern data | Keep a stateful pattern class in its existing SDK language | Compatible calls across SDKs do not imply compatible database values or an automatic data migration. Schema checks refuse some incompatible forms; they are not a general converter. | [Languages](languages.md), [#480](https://github.com/WasmKeep/wasmkeep/issues/480) |
| Rolling upgrades | Supported for the pairs named by the target release | The [0.17 upgrade guide](deploy/upgrading-to-0.17.md) lists the pairs that were tested. Patch upgrades do not raise the app's floor; the 0.16-to-0.17 finalization steps still apply. Finalizing a floor gives up rollback below it. | [Upgrade contract](cluster-upgrades.md) |

An open issue or a merged preparatory change does not remove a limitation.
Update this index when the fix is released and its acceptance evidence supports
the new claim. Keep historical benchmark results attached to the versions and
conditions they measured.
