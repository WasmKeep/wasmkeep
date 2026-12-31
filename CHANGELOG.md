# Changelog

Every version of WasmKeep, newest first, in a few points. **Full notes** has
each change and how to move. Before 1.0, any minor version (0.x) may change the
`wasmkeep:actor` interface, the formats in the bucket or the command line.

## Unreleased

- **A new way for a class to write, as a preview: `writes = "gated"`.** Many callers write to one actor, none is told "saved" before the bucket has the write, and the actor goes on meanwhile. Opt in per class, once the app's upgrade floor is 0.31.
- **Read before you switch a class to it:** `exec-durable` returns before the bucket has the write, and the answer waits instead. Commit before you call out, and before you stream an answer of 1 MiB or more.
- **An outcome that nobody knows is said so:** `503` with `x-wasmkeep-outcome: unknown`. Four metrics show the answers that wait, and the operator's pages say that they show what the bucket has.
- **Repaired:** in a `batched` class, `exec-durable` called while a component starts could fail and make the node give the actor up.
- **Repaired:** in a `batched` class, an event queued behind a failed upload could be lost, such as the end of a WebSocket.

[Full notes](docs/changelog/unreleased.md)

## 0.30.0 (2026-12-31)

- **HTTPS without a proxy, certificates included:** nodes order and renew them by themselves, from Let's Encrypt or another authority. Turn it on once every node runs this version.
- **Change things from the local page:** drain a node or go back one deploy, each shown before it happens and confirmed in your terminal. Sites of files get their own headers and redirects.
- **Try a change on a copy** of an app that reaches nobody, and ask **whether a person's data is gone** everywhere it could be.
- **Repaired:** a write that failed on a full disk could be backed up in place of the next good one. And a slow disk for the log no longer stops a node.

[Full notes](docs/changelog/0.30.0.md)

## 0.29.0 (2026-12-30)

- **Stability and speed, no new features.** The simulation now runs the server's own code for who owns an actor and for its uploads. The test that kills nodes also pauses one, moves its clock, and kills both nodes of a machine at once.
- **Upgrade in one step from 0.19 or later,** with every node stopped. A rolling upgrade still goes one minor version at a time.
- **Shorter waits:** the first call to an actor after a quiet time needs up to three fewer requests to the bucket, and after a node dies some requests are answered up to 3 seconds sooner.
- **Commands that say what is so:** a new app with `writes = "peer-held"` deploys at once, `cluster upgrade status` no longer leaves out an app that it cannot read, and `app format --enable` says which nodes it waits for.

[Full notes](docs/changelog/0.29.0.md)

## 0.28.0 (2026-12-30)

- **Before you finalize a cluster to 0.28, upgrade every machine that runs `wasmkeep` commands,** a backup host above all, and let no backup run meanwhile: an older `wasmkeep` cannot read the new backups, and what it backs up afterwards is restored only with a flag.
- **What a read answered stays true after a crash.** An upload that a lost node had left on its way could take an answer back, or leave an actor that no node opened. Each actor's record now says which history is its own. Backups say how certain they are of each actor.
- **An app moves to these records while it runs:** `wasmkeep app format --enable` closed it for more than 40 seconds before.
- **Deploy from GitHub Actions,** with the bucket key in the deploy step alone.

[Full notes](docs/changelog/0.28.0.md)

## 0.27.0 (2026-12-29)

- **Before you finalize a cluster to 0.27, upgrade every machine that runs `wasmkeep` commands,** a backup host too: an older `wasmkeep backup` does not read the new floor record of an encrypted app and completes no run.
- **Encrypt the files of an app that is already there,** while it is served: `wasmkeep state seal --files`, in three steps, once its state is encrypted.
- **Dead letters page by page,** from any place, and their deletion, in every SDK with a queue client. A class built with an older SDK now says so instead of answering `404`.
- **A release has 7 files, not 50:** the ready-made components are in one archive, and one signature covers every file.

[Full notes](docs/changelog/0.27.0.md)

## 0.26.1 (2026-12-29)

- **Restores that touch the wrong thing are refused:** a restore of one actor no longer lands in an app that was deleted and created again meanwhile, and `backup restore` goes by the bucket's clock, so a machine whose clock is ahead no longer takes a running node for a stopped one.
- **Encrypted apps:** `state seal --finish` or `state rotate-key --finish` beside a `backup restore` could leave actors that no node opens. Each now waits for the other or refuses.
- **A node opens on the newest deploy it knows of, with that deploy's secrets,** also after a lapse of its lease. `secrets` commands no longer make a change twice when the bucket does not answer.

[Full notes](docs/changelog/0.26.1.md)

## 0.26.0 (2026-12-29)

- **Encrypted files for an app that begins encrypted:** `deploy --encrypt` now covers an app's files as well as its state. Backups carry them, `verify --deep` opens each, and `deploy --recreate` gives the new app a new key. An app that is already there cannot be switched yet.
- **Scheduled jobs** from the project file; `wasmkeep app jobs` shows, pauses and runs them. A run that fails is handed over again with the same run ID, up to a number of attempts, so it can arrive more than once. `wasmkeep backup schedule` makes backups on a schedule.
- **Limits for each app,** SQL time and its queue included, so one busy app does not slow down the others on the same nodes.
- **`wasmkeep logs`** and a cluster page in the inspector; a node with a full disk keeps room to recover.

[Full notes](docs/changelog/0.26.0.md)

## 0.25.0 (2026-12-28)

- **Before you upgrade the command, give its keys one more right:** a deploy, a change to secrets and other changes now write to `changes/` first, and are refused without it. Backups are not concerned.
- **Who changed what, and what each app uses:** `wasmkeep app changes` lists each change with its time, its operator and how it ended; `wasmkeep app usage` has requests, computing time, storage calls and bytes by day or month.
- **A node put back from an older copy of its disk** finds that out and waits, where it could answer without the last writes.
- **21 alerts** in place of 12, and links through a node that let a player seek and a download resume.

[Full notes](docs/changelog/0.25.0.md)

## 0.24.0 (2026-12-27)

- **Workflows with named steps** in Rust, Python, Go, C and Zig, on one engine that a release has as `workflow.wasm`. You write each step; the engine saves its result and goes on after a crash. TypeScript keeps its own workflows.
- **Calls to outside services that say what happened:** a failed request tells whether it may have been sent, an answer can be read as it arrives, and `webhook.verify` checks who sent a webhook. With a guide and a small shop as an example.
- **An external S3 bucket as a binding,** for actors and fronts, in all six SDKs.
- **If you encrypted an app, upgrade every node:** what 0.23.1 left open for a node that comes back after a pause is closed but for one case, which the notes name.

[Full notes](docs/changelog/0.24.0.md)

## 0.23.1 (2026-12-27)

- **If you encrypted an app with 0.22.0 or 0.23.0, upgrade every node.** A node that stood still while the app was being encrypted could write in the clear for some seconds, if an older `state-keys/current` was put back into the bucket just then. The notes say how to see whether it happened. An app that is not encrypted is not concerned.

[Full notes](docs/changelog/0.23.1.md)

## 0.23.0 (2026-12-27)

- **A test kit:** your app on a real node that dies at the write you choose, in your own test runner, from Rust, TypeScript, Python, Go, C and Zig. `every_death` tries each write.
- **An easier start:** a build that fails for want of a tool says which, and what to type; `install.sh` puts a release's binary on Linux in place, or with `--server` a node with its user and unit.
- **Live data in a page:** `live` and `openRoom` in `@wasmkeep/sdk/browser`, with React hooks, over a big room; and a front in any language serves the rooms of its page with one call.
- The page's client of a big room stops when its access has ended, and says so. It tried for ever.

[Full notes](docs/changelog/0.23.0.md)

## 0.22.0 (2026-12-27)

- **The state of an app's actors can be encrypted in the bucket,** and in its backups, with a key that the bucket does not hold. It is off until you turn it on, app by app, and then there is no way back. Files are not encrypted.
- **A client of a big room can be disconnected at once,** when its access is taken away: `disconnect` of the room's client, in every SDK.
- **TypeScript: the classes behind a sharded map, a counting tree, a big room and a database are gone** (deprecated in 0.20 and 0.21). A release has them as components, and the data stays. A build that calls one says what to deploy. What you deployed runs on.
- Some old names in TypeScript, Go, C and Zig went, for the one that every SDK has; `check` and `repair` of a map in TypeScript are `shard.Operator` alone.

[Full notes](docs/changelog/0.22.0.md)

## 0.21.1 (2026-12-26)

- An alarm of an actor that cannot start (its `on-init` fails after a deploy) was tried thousands of times a second, and then waited up to five minutes, even once a deploy had mended it. It keeps its pauses now, and runs within about a second of the next deploy or change of a secret.

[Full notes](docs/changelog/0.21.1.md)

## 0.21.0 (2026-12-26)

- **Sharded maps (preview):** after a restore, `wasmkeep map check` finds an app's maps and says what each needs, and `wasmkeep map repair` holds, repairs and opens them again in one command.
- A release carries the classes of a database kept by one actor, a counting tree and a big room (preview), ready to deploy with an app in any language. Those written in TypeScript are deprecated and go in 0.22.
- Python, Go, C and Zig write an app's front, and are clients of that database; a client in any language brings its schema.
- Files: a delete, or the end of a large write, from an event that was cut takes nothing from a later write of the file any more. A restart after a deploy compiles nothing again.

[Full notes](docs/changelog/0.21.0.md)

## 0.20.2 (2026-12-26)

- **C and Zig, security:** the value of a request's header could turn into another text once the next header was read, since 0.1.0, so a check of a token could come out wrong. Build your C and Zig components again and deploy them.
- **Rust, big rooms (preview):** a room that broadcasts only what is durable (`handler::init(true)`) did so only until it hibernated, moved or restarted, since 0.6.0. Build its class again and deploy it.
- **Sharded maps (preview):** a `repair` less than 31 s after the hold could leave a range that no shard serves. No row was lost. Build the shards' class again, or take this version's `sharded-kv.wasm`.
- `deploy --recreate` warns of nodes that are too old for the new app.

[Full notes](docs/changelog/0.20.2.md)

## 0.20.1 (2026-12-26)

- **The first 0.20 that is published; from 0.19.3, read [0.20.0](docs/changelog/0.20.0.md) too.** Breaking: finalize every app at 0.19 before you install it.
- **TypeScript, security:** `Math.random()` gave the same numbers in every actor and to every request of a front, since 0.1.0. Build your TypeScript components again, and replace every token and secret that was made with it. `crypto.randomUUID()` and `crypto.getRandomValues()` are there now.
- Rust: 46 powers of two (such as 2^-44) arrived off by the last bit through the client of a database kept by one actor and typed clients, since 0.4.2. Build the components that use them again.
- A deploy opens no sharded map (preview) that is on hold and that it leaves out; a big room (preview) mends itself when its parts do not agree after a restore; and a node gives back the memory that compiling a component took: 283 MB instead of 845 after three deploys of one in Python.

[Full notes](docs/changelog/0.20.1.md)

## 0.20.0 (2026-12-26)

Tagged, and never published: all of it comes with 0.20.1.

- **Breaking:** finalize every app at 0.19 before you install this version, which refuses one that is not. When you build with the new SDKs, some errors, headers and defaults differ: the notes say what, by language. `cluster verify` can end with 3.
- Python, Go, C and Zig get files, PostgreSQL, MySQL, Redis and NATS, several calls at once, and `flush`. One call has one name in every SDK.
- An actor notices when the whole app was restored, also from an old backup, so its queues and counters give no number twice.
- Sharded maps (preview) get an operator, a ready component that repairs a map after a restore and says what to do next. A map needs no Rust toolchain any more.

[Full notes](docs/changelog/0.20.0.md)

## 0.19.3 (2026-12-26)

- **After a restore, no number is given twice.** `wasmkeep actor restore` took an actor's counters back, so a queue could lose a new message to a late `ack`, a counting tree could skip new adds, a page open on a room could miss messages, and `compare_and_set` could overwrite something never seen. If you use one of these, rebuild its class with this version, and read in the notes what to do about backups made before that.
- Files that the delete of an actor left in the bucket, because the bucket refused or an upload came late, are removed later in every app. The warning about "a record nobody could judge" no longer follows an ordinary delete.

[Full notes](docs/changelog/0.19.3.md)

## 0.19.2 (2026-12-25)

- Sharded maps (preview): after you put the directory and a shard back, `repair` could take its first step before it showed which newer rows it would leave behind. Build the app that calls `repair` again; the notes say how to look at a map that was repaired so.
- Rust, files: a `blobs::Reader` kept for a later event told the end of the file where the host had only closed it, so a cut file could be taken for a whole one. It is an error now. Build apps that keep one again.

[Full notes](docs/changelog/0.19.2.md)

## 0.19.1 (2026-12-25)

- Upgrade soon if a class has `writes = "peer-held"`: after a stop of all nodes with a slow bucket, acknowledged writes could stay on one node's disk until somebody called the actor. The node now brings them into the bucket by itself.
- A clean stop is no longer held up, or counted as incomplete, by a clean-up delete that a slow bucket does not answer. So the quick restart of 0.19 works more often.
- `wasmkeep cluster forget` waits until a stopped node is 41 seconds old, so that nothing late from it can disturb a restore of the whole app right after.
- Sharded maps (preview): if a class is written in TypeScript, build and deploy it with this version before you restore a part of a map. Until then, the restore could cost rows.

[Full notes](docs/changelog/0.19.1.md)

## 0.19.0 (2026-12-25)

- **Breaking:** go through the table of the [upgrade page](https://github.com/WasmKeep/wasmkeep/blob/v0.26.1/docs/deploy/upgrading-to-0.19.md) first. `actor restore` needs every node on 0.19 and the actor then waits 31 seconds, names that start with `WASMKEEP_HOST_` are refused, and a single server's data directory no longer joins a cluster by itself.
- What a restore, a delete, a rollback or a file write answers holds, also when a node or an answer of the bucket is lost at the wrong moment. SQL limits now stop a statement inside one row and one sort.
- After a clean stop, a node of a cluster of three was ready in 4 seconds instead of 20. `wasmkeep serve --project` puts a project on one server without a bucket.
- 0.19 is the last version that takes over apps from older ones: finalize each app at 0.19 before you install 0.20.

[Full notes](docs/changelog/0.19.0.md)

## Older versions

- [0.18.7](docs/changelog/0.18.7.md) (2026-12-25): Upgrade soon if you run a cluster: after an event was cut at one exact moment, a later `flush` could say that everything is durable though that event's writes were not in the bucket. A failover then lost them. Classes with strict writes, the default. We know of no case outside our tests.
- [0.18.6](docs/changelog/0.18.6.md) (2026-12-25): Upgrade soon: this version closes a group of faults that could lose data in rare moments, such as a node that dies or an answer of the bucket that is lost at one exact point. Found by reading; we know of no case outside our tests.
- [0.18.5](docs/changelog/0.18.5.md) (2026-12-24): Upgrade soon if a class has `writes = "peer-held"`: since 0.13, an actor that one node held for over an hour could answer `503` for good after that node was lost. No write was lost, and an actor that is stuck answers again once a node runs this version.
- [0.18.4](docs/changelog/0.18.4.md) (2026-12-24): Act now if a class of an aggregation tree or of a large room has `expire-after-idle`: that limit deletes their parts one by one, and with them totals and messages. Take the limit off with a deploy, then upgrade.
- [0.18.3](docs/changelog/0.18.3.md) (2026-12-24): Act now if a class of a sharded map has `expire-after-idle`: since 0.12.0, that limit deletes parts of the map that nobody used for a while, with their rows and without an error. Take the limit off with a deploy, then upgrade.
- [0.18.2](docs/changelog/0.18.2.md) (2026-12-24): Upgrade soon if you restored a shard of a sharded key-value map: since 0.17.0, `check` could say clean while that shard served old rows. The fix is in the SDKs, so build and deploy your app again.
- [0.18.1](docs/changelog/0.18.1.md) (2026-12-23): Upgrade soon if your actors write with `RETURNING`: since 0.1.0, such a write could answer an error and be there all the same, so trying again could write twice.
- [0.18.0](docs/changelog/0.18.0.md) (2026-12-23, breaking): Make each `--connection` file private before you upgrade. A node does not start with one that others can open, which is how Kubernetes and Docker Swarm mount a secret by default. Restoring many small objects is 10 to 30 times faster. Cancelling a restore in place with 0.18 no longer loses the app's files. Run `wasmkeep backup verify` again on an archive you count on: it now reads the files too.
- [0.17.6](docs/changelog/0.17.6.md) (2026-12-22): Upgrade soon if you use `expire-after-idle`: in rare cases, an actor could be deleted shortly after it was used.
- [0.17.5](docs/changelog/0.17.5.md) (2026-12-22, breaking): Redis `SWAPDB` is refused, and so are blocks of statements (`IF`, `LOOP` and others) on MySQL and MariaDB. Upgrade soon if a node gives code you do not fully trust a Redis, Valkey, MySQL, MariaDB or PostgreSQL connection: what it lets through is checked more strictly.
- [0.17.4](docs/changelog/0.17.4.md) (2026-12-22): On a sharded map, `clear_aside` could lose rows while a shard did not answer. Rebuild the class that calls it to get the fix.
- [0.17.3](docs/changelog/0.17.3.md) (2026-12-22): A secret set just before a deploy that needs it is ready when the deploy is. Before, the app could answer 503 for a short time.
- [0.17.2](docs/changelog/0.17.2.md) (2026-12-21, breaking): `wasmkeep inspect` writes its one-time link to a private file, no longer to the terminal. Fixes to moves of actors that are cancelled, and to what a node remembers of nodes that left.
- [0.17.1](docs/changelog/0.17.1.md) (2026-12-20, breaking): `serve --node-file` refuses the three trace flags. Move them to `[process]` in the node file before you upgrade. A move no longer leaves an actor on no node when its target starts to drain.
- [0.17.0](docs/changelog/0.17.0.md) (2026-12-20, breaking): An app no longer sees the error text of a SQL or Redis server, which goes to the node's log. Match the error's code, or the first word of a Redis error. Repairing a sharded map after a restore no longer drops newer writes in several cases.
- [0.16.1](docs/changelog/0.16.1.md) (2026-12-19, breaking): A query on the exact labels of the metric `wasmkeep_bucket_requests_total` must now sum over a new one, `family`. Go actors no longer run out of memory from the data they read. Rebuild them to get the fix.
- [0.16.0](docs/changelog/0.16.0.md) (2026-12-18, breaking): Redis `MIGRATE` and `SENTINEL` are refused. Scripts are too, unless the Redis user cannot run `MIGRATE` and `CLUSTER MEET`. One limit on database connections can cover the whole cluster (`pool-total`).
- [0.15.1](docs/changelog/0.15.1.md) (2026-12-15): What a deleted actor leaves in the bucket no longer stays for good when a second node had taken the actor. Delete again an actor left that way.
- [0.15.0](docs/changelog/0.15.0.md) (2026-12-13, breaking): `wasmkeep cluster markers clean` is gone. Before you upgrade, run it with 0.14 for every app that is not clean. Apps can connect to MySQL, MariaDB, NATS and Redis clusters, and use PostgreSQL transactions across calls.
- [0.14.1](docs/changelog/0.14.1.md) (2026-12-11): Restoring an app, or deploying a deleted one again, no longer conflicts with the removal of its old versions, once every `wasmkeep` command you use is 0.14.1 or later.
- [0.14.0](docs/changelog/0.14.0.md) (2026-12-11, breaking): The Go SDK needs Go 1.27.1 or newer, and TinyGo 0.43 or newer. Apps can connect to Redis and Valkey.
- [0.13.1](docs/changelog/0.13.1.md) (2026-12-10, breaking): Read an HTTP response in the event that sent the request, and pass at most 32 MiB to one SQL call. Deleting an actor erases its data once more after 30 seconds, in case a late upload brought it back.
- [0.13.0](docs/changelog/0.13.0.md) (2026-12-08, breaking): An outbound HTTP request ends with the event that sent it, and in Go, `Body()` and `Text()` panic when a request's body was cut short. Apps can connect to PostgreSQL through a pool the node keeps, without seeing the database's URL.
- [0.12.0](docs/changelog/0.12.0.md) (2026-12-07, breaking): The data that waits for slow WebSocket clients is limited per client address, app and node. Behind a load balancer, raise `--max-queued-bytes-per-node`. A write can be confirmed as soon as a second node holds it (you choose this per class).
- [0.11.0](docs/changelog/0.11.0.md) (2026-12-01, breaking): Run `wasmkeep cluster markers clean` for every app before you upgrade a node. A 0.11 node does not start without it. Apps can count and sum across many actors (preview).
- [0.10.1](docs/changelog/0.10.1.md) (2026-11-30): An actor is less likely to run on two nodes at once when the bucket returns out-of-date data.
- [0.10.0](docs/changelog/0.10.0.md) (2026-11-30, breaking): An edge of a big room that you move by hand goes back to its home node after a minute. Start nodes with `--no-rebalance` to place edges yourself. One slow renewal no longer makes a node lose its actors, and a late `wasmkeep cluster fence` no longer frees those of a running node.
- [0.9.2](docs/changelog/0.9.2.md) (2026-11-28): `wasmkeep cluster upgrade finalize` works with every node stopped. Only the `wasmkeep` that runs it needs 0.9.2.
- [0.9.1](docs/changelog/0.9.1.md) (2026-11-28): Tagged, not released: 0.9.2 carries its changes.
- [0.9.0](docs/changelog/0.9.0.md) (2026-11-26, breaking): Go through 0.8 first, and upgrade backup jobs too: 0.8 cannot read a backup made once the upgrade is finalized. A cluster can be upgraded one node at a time.
- [0.8.1](docs/changelog/0.8.1.md) (2026-11-25): Security: upgrade if you run 0.7.0 or 0.8.0, where a `LIKE` or `GLOB` pattern in SQL could stop a node with every app it serves.
- [0.8.0](docs/changelog/0.8.0.md) (2026-11-24, breaking): A node does not start with an `--env` file that others can open, and several limits are tighter. A node no longer drops an app and its local files when it cannot read them.
- [0.7.0](docs/changelog/0.7.0.md) (2026-11-22, breaking): Upgrade every node together, and deploy a room's five classes together with its front. Big rooms are no longer a preview.
- [0.6.0](docs/changelog/0.6.0.md) (2026-11-19, breaking): Security: an actor's code could stop the node. Logs go to stderr only, and a node cannot go back below 0.6.0 once an app uses files. One process can serve several apps.
- [0.5.1](docs/changelog/0.5.1.md) (2026-11-17, breaking): In TypeScript, `http.fetch(...).headers` holds only the first `Set-Cookie`: read them all in `fields`. Commands that delete or restore can be resumed.
- [0.5.0](docs/changelog/0.5.0.md) (2026-11-17, breaking): With an open-file limit of 1,024, a node keeps at most 144 sockets and 96 actors, not 192. New: backups while the cluster runs, rate limits, and batched writes, the last of which a node's failure can lose.
- [0.4.2](docs/changelog/0.4.2.md) (2026-11-15): Deploy what you build with its TypeScript or Python SDK only once every node runs 0.4.2. New: delete an actor or a whole app, which cannot be undone, and let idle actors expire.
- [0.4.1](docs/changelog/0.4.1.md) (2026-11-14): An app's front can hand a WebSocket to an actor. A room deleted while its sockets are open stays deleted.
- [0.4.0](docs/changelog/0.4.0.md) (2026-11-14, breaking): Stop every node for a one-time move of the bucket's data, and back it up first: there is no way back once a node has started. An app's actors and front are deployed together.
- [0.3.0](docs/changelog/0.3.0.md) (2026-11-13, breaking): Upgrade every node together. A tenant can have only one app on a bucket prefix. Clients that only listen no longer miss a room's messages, and most reads wait while a failed node's actors move.
- [0.2.0](docs/changelog/0.2.0.md) (2026-11-12): Upgrade every node together, and start each again on the same bucket and prefix: after a crash its disk may lack writes the bucket has. SDKs install from their registries.
- [0.1.0](docs/changelog/0.1.0.md) (2026-11-10): The first release, for trying WasmKeep and not for production.
