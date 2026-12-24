# Upgrading before 0.15

This page is for a cluster, or a bucket, last run by a version before 0.15.
There is no direct way from there to a current version. **Go one minor version at
a time, and finalize each app at each version from 0.9 on**, up to 0.14; then
follow [upgrading to 0.15](upgrading-to-0.15.md) and the pages after it. A node
refuses to start over an app that skipped a step, and its log says what to do.

These steps are no longer tested.

At each step, do what the page of that version asks, with the `wasmkeep` command
it names. The pages are kept as they were in the sources of 0.17.6:

| To | From | What you must not miss |
| --- | --- | --- |
| [0.4](https://github.com/WasmKeep/wasmkeep/blob/v0.17.6/docs/deploy/upgrading-to-0.4.md) | 0.2, 0.3 | The bucket's layout changes once, with every node stopped: `wasmkeep cluster migrate`, run with **0.8.1**, the last release that has it. Remove the old keys with 0.8.1 too |
| [0.5](https://github.com/WasmKeep/wasmkeep/blob/v0.17.6/docs/deploy/upgrading-to-0.5.md) | 0.4 | Upgrade every node, then deploy |
| [0.6](https://github.com/WasmKeep/wasmkeep/blob/v0.17.6/docs/deploy/upgrading-to-0.6.md) | 0.5 | Upgrade every node before you add a second app to a process |
| [0.7](https://github.com/WasmKeep/wasmkeep/blob/v0.17.6/docs/deploy/upgrading-to-0.7.md) | 0.6 | Stop every node. A big room needs its new `pusher` class |
| [0.8](https://github.com/WasmKeep/wasmkeep/blob/v0.17.6/docs/deploy/upgrading-to-0.8.md) | 0.7 | Stop every node. Env files, the secrets key, and the data and cache directories must not be open to other accounts. End on 0.8.1 |
| [0.9](https://github.com/WasmKeep/wasmkeep/blob/v0.17.6/docs/deploy/upgrading-to-0.9.md) | 0.8.1 | The first `wasmkeep cluster upgrade finalize` |
| [0.10](https://github.com/WasmKeep/wasmkeep/blob/v0.17.6/docs/deploy/upgrading-to-0.10.md) | 0.9 | Finalize |
| [0.11](https://github.com/WasmKeep/wasmkeep/blob/v0.17.6/docs/deploy/upgrading-to-0.11.md) | 0.10 | A node refuses an app whose lease markers are not cleaned. `wasmkeep cluster upgrade status` lists them, also for apps that no node serves; `wasmkeep cluster markers clean` cleans them, and 0.14 is the last version that has it |
| [0.12](https://github.com/WasmKeep/wasmkeep/blob/v0.17.6/docs/deploy/upgrading-to-0.12.md) | 0.11 | Finalize at 0.11 first |
| [0.13](https://github.com/WasmKeep/wasmkeep/blob/v0.17.6/docs/deploy/upgrading-to-0.13.md) | 0.12 | Finalize at 0.12 first. A clean stop can take about 31 s: give the service 35 s |
| [0.14](https://github.com/WasmKeep/wasmkeep/blob/v0.17.6/docs/deploy/upgrading-to-0.14.md) | 0.13 | Finalize at 0.13 first |

Take a backup before the first step
([with the cluster stopped](backup-and-restore.md#with-the-cluster-stopped-restorable)).
