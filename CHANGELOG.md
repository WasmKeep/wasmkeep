# Changelog

Every version of WasmKeep, newest first. Each minor version has one page, with
all its patches, their dates and every change. Before 1.0, any minor version
(0.x) may change the `wasmkeep:actor` interface, the formats in the bucket or
the command line.

## Unreleased

Gated writes are ready for daily use, and no single step of SQL holds the other apps up.

- **`writes = "gated"` is no longer a preview.** Many callers can write to one actor quickly, and nobody is told "saved" before the bucket has it. In our tests a node was killed 29 times and the bucket stopped for a minute five times: no confirmed write was lost.
- **Held answers have a firm limit:** 64 MiB for a node, whatever the bucket does.
- **SQL limits also stop one long step,** such as a `DELETE` of hundreds of megabytes or a function on a large JSON document. Full text queries of thousands of words are many times faster.
- **Before you upgrade, look at your `gated` classes:** a caller that takes nothing of its answer for 30 seconds now loses the rest of it, and long error texts are cut.

[Full notes](docs/changelog/unreleased.md)

## 0.32

Busy apps leave room for the others on their server, and a class can change how it writes while its actors are busy.

[Full notes](docs/changelog/0.32.md)

### 0.32.1 (2027-01-02)

- **Repaired in `peer-held` classes:** after a break of the bucket, an actor could stay down until a dead node was back, although nothing was lost. Its own node now takes it up again.
- **Automatic HTTPS is tested with Let's Encrypt itself,** on three servers.
- **New figures in the docs:** the kill test of 0.32.0 (no write lost that may not be lost), WasmKeep's speed, and the comparison with workerd, celld and Rivet.

### 0.32.0 (2027-01-01)

- **Long SQL of one app slows the other apps of its node less.** Long queries of an app take turns, and no app takes all the threads for SQL.
- **A new `writes` mode reaches busy actors too.** An actor changes between two events, however busy it is. Before, one that left `peer-held` could go on in the old mode for days.
- **Repaired in `gated` classes:** many deletes at once, or one that failed early, could make actors wait for each other. And code of an older deploy no longer starts on data that a newer one has used.
- **Before you upgrade, look at your error handling:** the database client now says `Call` (the outcome is unknown) where it said `Refused` for an answer that it could not read. `map repair` and `backup verify` no longer take a hold or a backup that is not theirs.

## 0.31

A new way for a class to write, as a preview: with `writes = "gated"`, an actor goes on working while its answers wait until the bucket has the data. Nobody is told "saved" too early.

[Full notes](docs/changelog/0.31.md)

### 0.31.1 (2027-01-01)

- **Backup and restore are safer.** A second restore no longer undoes the first in silence, a restore into another place no longer replaces code and secrets that are there, and `backup prune` always keeps the newest backups that can be restored.
- **Before you upgrade, look at your scripts:** `actor accept-loss` without a terminal needs `--yes`, and a restore without `--run` refuses an undo run.
- **Files that a node creates in its data directory are private to its user,** whatever the umask. SQL that a component runs while it starts can no longer spill over into the first event.
- **New docs and README:** a quickstart of five minutes, code first, and four more example apps in TypeScript.

### 0.31.0 (2026-12-31)

- **A new way for a class to write, as a preview: `writes = "gated"`.** Many callers write to one actor, none is told "saved" before the bucket has the write, and the actor goes on meanwhile. Opt in per class, once the app's upgrade floor is 0.31.
- **Read before you switch a class to it:** `exec-durable` returns before the bucket has the write, and the answer waits instead. Commit before you call out, and before you stream an answer of 1 MiB or more.
- **An outcome that nobody knows is said so:** `503` with `x-wasmkeep-outcome: unknown`. Four metrics show the answers that wait, and the operator's pages say that they show what the bucket has.
- **Repaired in a `batched` class:** `exec-durable` called while a component starts could make the node give the actor up, and an event queued behind a failed upload could be lost, such as the end of a WebSocket.

## 0.30

Nodes get and renew their own HTTPS certificates, so you need no proxy. You can drain a node or go back one deploy from the local page, and try a change on a copy of an app.

[Full notes](docs/changelog/0.30.md)

### 0.30.0 (2026-12-31)

- **HTTPS without a proxy, certificates included:** nodes order and renew them by themselves, from Let's Encrypt or another authority. Turn it on once every node runs this version.
- **Change things from the local page:** drain a node or go back one deploy, each shown before it happens and confirmed in your terminal. Sites of files get their own headers and redirects.
- **Try a change on a copy** of an app that reaches nobody, and ask **whether a person's data is gone** everywhere it could be.
- **Repaired:** a write that failed on a full disk could be backed up in place of the next good one. And a slow disk for the log no longer stops a node.

## Older versions

| Version | Released | What it brought |
| --- | --- | --- |
| [0.29](docs/changelog/0.29.md) | 2026-12-30 | Stability and speed: harder tests, shorter waits, and an upgrade in one step from 0.19 or later when every node is stopped. |
| [0.28](docs/changelog/0.28.md) | 2026-12-30 | What a read answered stays true after a crash, because each actor's record now says which history is its own. You can deploy from GitHub Actions. |
| [0.27](docs/changelog/0.27.md) | 2026-12-29 | Files of an app that is already running can be encrypted, and dead letters of a queue can be read and deleted page by page. |
| [0.26](docs/changelog/0.26.md) | 2026-12-29 | Scheduled jobs, limits for each app, `wasmkeep logs`, and encrypted files for an app that starts encrypted. |
| [0.25](docs/changelog/0.25.md) | 2026-12-28 | See who changed an app and what each app uses. A node put back from an old copy of its disk finds out and waits. |
| [0.24](docs/changelog/0.24.md) | 2026-12-27 | Workflows with named steps in every language, calls to outside services that say what happened, and your own S3 bucket as a connection. |
| [0.23](docs/changelog/0.23.md) | 2026-12-27 | A test kit that kills a node at the write you choose, an easier installation, and live data in a web page. |
| [0.22](docs/changelog/0.22.md) | 2026-12-27 | The data of an app's actors can be encrypted in the bucket, with a key that the bucket does not hold. |
| [0.21](docs/changelog/0.21.md) | 2026-12-26 | One command checks and repairs sharded maps after a restore, and an app in any language can use a ready-made database, counting tree or big room. |
| [0.20](docs/changelog/0.20.md) | 2026-12-26 | Files, PostgreSQL, MySQL, Redis and NATS in Python, Go, C and Zig, with the same names in every SDK. Finalize every app at 0.19 first. |
| [0.19](docs/changelog/0.19.md) | 2026-12-25 to 2026-12-26 | What a restore, a delete, a rollback or a file write answers holds, even when a node or an answer of the bucket is lost. A node restarts faster after a clean stop. |
| [0.18](docs/changelog/0.18.md) | 2026-12-23 to 2026-12-25 | Safer defaults for connection files and outbound requests, and much faster restores of small objects. The patches close rare ways to lose data: take the last one. |
| [0.17](docs/changelog/0.17.md) | 2026-12-20 to 2026-12-22 | A busy node can move running actors to lighter ones, a sharded map can split and merge by size, and a node at rest reads the bucket much less. |
| [0.16](docs/changelog/0.16.md) | 2026-12-18 to 2026-12-19 | One limit on database connections for the whole cluster, HTTP requests from actors in Python, C and Zig, and a check and repair of sharded maps after a restore. |
| [0.15](docs/changelog/0.15.md) | 2026-12-13 to 2026-12-15 | Connections to MySQL, MariaDB, NATS and Redis clusters, and PostgreSQL transactions across calls. The records of deleted actors no longer stay in the bucket for good. |
| [0.14](docs/changelog/0.14.md) | 2026-12-11 | Connections to Redis and Valkey, and actors built for WASI 0.3 beside the others, as an experiment. |
| [0.13](docs/changelog/0.13.md) | 2026-12-08 to 2026-12-10 | Connections to PostgreSQL, through a pool that the node keeps. The app never sees the database's URL. |
| [0.12](docs/changelog/0.12.md) | 2026-12-07 | A write can be confirmed as soon as a second node holds it. One WebSocket can reach several actors, and a key-value store can be sharded, as a preview. |
| [0.11](docs/changelog/0.11.md) | 2026-12-01 | Apps can count and sum across many actors, as a preview, and `wasmkeep feed` can write to PostgreSQL. |
| [0.10](docs/changelog/0.10.md) | 2026-11-30 | A cluster looks after itself between upgrades: what stopped nodes leave behind is removed, and one slow renewal no longer makes a node lose its actors. |
| [0.9](docs/changelog/0.9.md) | 2026-11-26 to 2026-11-28 | A cluster can be upgraded one node at a time, `wasmkeep cluster verify` checks that a bucket is whole, and traces can be sent out. |
| [0.8](docs/changelog/0.8.md) | 2026-11-24 to 2026-11-25 | Big rooms spread over the nodes by themselves, idle actors take less room in the bucket, and a node is better protected. |
| [0.7](docs/changelog/0.7.md) | 2026-11-22 | Big rooms are no longer a preview, a slow bucket no longer makes nodes distrust each other, and new metrics show where the time goes. |
| [0.6](docs/changelog/0.6.md) | 2026-11-19 | Several apps in one process, files, static assets, a change feed, a local page to look at a bucket, and big rooms as a preview. |
| [0.5](docs/changelog/0.5.md) | 2026-11-17 | Backups while the cluster runs, export and queries of an actor's data, rate limits, and batched writes. |
| [0.4](docs/changelog/0.4.md) | 2026-11-14 to 2026-11-15 | An app's actors and its front are deployed and rolled back together, with one project file. The patches bring WebSockets through the front, and deleting an actor or a whole app. |
| [0.3](docs/changelog/0.3.md) | 2026-11-13 | Reliable enough to leave running: many requests wait while a dead node's actors move, and known ways for a cluster to stall are fixed. |
| [0.2](docs/changelog/0.2.md) | 2026-11-12 | The SDKs install from their registries, and you can try WasmKeep without a toolchain. |
| [0.1](docs/changelog/0.1.md) | 2026-11-10 | The first release: actors with a SQLite database each, on one node or a cluster, to try and not for production. |
