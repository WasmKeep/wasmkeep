# Troubleshooting

Find what you see, then the cause and what to do.

| You see | Go to |
| --- | --- |
| `503` | [503](#503-service-unavailable) |
| `504` | [504](#504-gateway-timeout) |
| `400`, `403`, `404`, `408`, `409`, `412`, `413`, `421`, `429`, `431`, `507` | [Other status codes](#other-status-codes) |
| `/_wasmkeep/ready` answers `not ready` | [Node not ready](#node-not-ready) |
| `wasmkeep serve` stops at once | [A node that refuses to start](#a-node-that-refuses-to-start) |
| `cannot apply the deployed version` | [A node cannot run the new version](#a-node-cannot-run-the-new-version) |
| Every request to one actor answers `500 actor error` | [A database that belongs to another actor](#a-database-that-belongs-to-another-actor) |
| `a signed hop refused` in the log | [Signature refusals](#signature-refusals) |
| Memory that does not go down | [Memory stays high](#memory-stays-high) |

**Where the reason is.** Answers to clients say little on purpose.

| Look at | It tells you |
| --- | --- |
| The body of the answer | A short text, such as `actor unavailable`. The tables below list them. |
| The node's log | A warning with the reason. `RUST_LOG=debug` shows more. |
| The [metrics page](monitoring.md#metrics) | `wasmkeep_not_ready{reason}`, `wasmkeep_admission_refused_total{reason}`, and the series below |
| [`wasmkeep cluster status`](cluster-operations.md#checking-a-cluster) | Which nodes are live, and what each one does |
| [`wasmkeep cluster diagnose`](../deploy/buckets.md) | Whether the bucket does what a cluster needs |

## Can I send the request again?

| The answer has | It means | Do |
| --- | --- | --- |
| `Retry-After: N` | WasmKeep did not run the request. Only the open handler of a new WebSocket may have run. | Send it again after N seconds, plus a random wait, and with a limit |
| `x-wasmkeep-outcome: unknown` | It may have run | Repeat it only if it is [safe to repeat](../build/what-saved-means.md#make-retries-safe) |
| Neither | Your actor or a proxy answered, or a retry does not help | Look at the body |

`Retry-After` is 5 for `too many connections`, the seconds left for a rate limit
or a restored actor, and 1 for most others.

## 503 Service Unavailable

**A node or an actor that cannot run now:**

| Body | Cause | Do |
| --- | --- | --- |
| `not ready` | The node is not ready | [Node not ready](#node-not-ready) |
| `this node cannot run the actor now; retry` | A value is missing (`--requires`), the bucket does not answer, the app's secrets cannot be opened, the actor already ran a newer version, or the call waited over 30 s | The log has the same words, with the actor and the cause. `wasmkeep_admission_unavailable_total{cause}` counts them. A create right after a delete of the same name: retry. |
| `actor unavailable` | The same, before the actor was looked at | See the warning `event not run` in the log, and `wasmkeep_admission_refused_total{reason="unavailable"}` |
| `actor capacity unavailable` | `--max-instances` instances are live. See `wasmkeep_admission_refused_total{reason="capacity"}`. | Raise it if you have the memory, or add a node. See `wasmkeep_actors_resident`. |
| `actor restore pending` | A new WebSocket, while [`actor restore`](actor-data-access.md) puts back an older state | Retry |
| `actor restored; it waits before it runs again; retry` | You restored the actor. It runs again after about 31 s. | [Wait](actor-data-access.md#while-a-restored-actor-waits). `wasmkeep_restored_actors_waiting` counts them. The wait begins again if the actor changes nodes. |
| `actor moving; reconnect`, `node draining; reconnect`, `actor ownership is changing; retry` | The actor goes to another node | Retry |
| `this node cannot serve the app now; retry` | The front misses a value (`--front-requires`), or the app's secrets cannot be opened | Set the value or give the key. See `wasmkeep_front_requests_total{outcome="unconfigured"}`. |
| `this node is busy; retry` | No free place for the front | Raise `--max-front-requests`. See `wasmkeep_front_requests_total{outcome="busy"}` and `wasmkeep_front_slots_in_use`. |
| `this app is starting; retry`, `app unavailable; retry` | The app starts again on this node, or its rules are not up to date | Retry. If it lasts, see [Node not ready](#node-not-ready). |
| `this app was deleted`, without `Retry-After` | The app is [deleted](cluster-operations.md#deleting-an-app) for good | Nothing to retry |

**Another node:**

| Body | Cause | Do |
| --- | --- | --- |
| `the actor's node did not answer; retry`, `the actor's node is not reachable; retry`, `the actor's node is no longer trusted; retry` | The node that runs the actor died, stops or cannot be reached | Retry for 15 to 25 s: [when a server dies](failover-and-scaling.md#what-callers-see). See `wasmkeep_failover_waits_total{outcome}`, `wasmkeep_forwards_total` and `wasmkeep_failovers_total`. |
| `the actor waits for a node that may have its last writes; retry` | Two nodes are gone, or one came back with another disk | **Do not delete any data directory.** Follow [An actor that waits for its witness](cluster-operations.md#an-actor-that-waits-for-its-witness). |
| `this hop is refused; retry` | A call from another node was refused | [Signature refusals](#signature-refusals) |
| `not this app's node` | The request went to a node that serves another app | Check `--advertise`, `--app` and the bucket prefix of each node |
| `refused: sent by a node of an older version ...` | Nodes of versions that do not work together | Stop every node and [upgrade them together](upgrading.md#with-every-node-stopped) |

**Connections and files:**

| Body | Cause | Do |
| --- | --- | --- |
| `too many connections`, `Retry-After: 5` | A new WebSocket over `--max-sockets-per-actor`, or the limit of the app or node | [Socket limits](../reference/socket-limits.md), or [split a large room](../build/hot-actors.md). Compare `wasmkeep_socket_sessions` with `wasmkeep_socket_limit_effective`. |
| `socket capacity exhausted; retry` | A new WebSocket over `--max-sockets-per-app` or `--max-sockets-per-node` | The same |
| `this app has all the connections it may hold now; retry` | One app of [several on a node](../deploy/several-apps.md) uses its share of `--max-connections` | Raise `--max-connections`. See `wasmkeep_budget_share_in_use`. |
| `asset unavailable; retry` | A [static file](../build/static-assets.md) is missing or damaged in the bucket | Deploy again. See `wasmkeep_asset_fetches_total{outcome}`: `unavailable`, `digest_mismatch`. |
| `the file cannot be read now; retry`, `the file cannot be written now; retry`, `links are not served yet; retry` | A [file](../build/files.md) request could not reach the bucket, or uploads fill the space for them on the node | Retry. See `wasmkeep_blob_ops_total{outcome}`. |

## 504 Gateway Timeout

`the actor's node did not answer in time`: the request reached the actor's node,
and no answer came in 30 s. **It may have run.** Mostly that node died. See
`wasmkeep_forwards_total` and `wasmkeep_heartbeat_age_milliseconds`.

A load balancer can send a 504 of its own. Its timeout must be longer than
`--failover-wait-secs`, 25 s by default
([load balancer](../deploy/front-door.md)).

## Other status codes

| Status | Body or place | Cause | Do |
| --- | --- | --- | --- |
| 400 | `bad actor path` | The [address](../build/concepts.md#addresses) is wrong | Correct it |
| 400 | `a request needs exactly one Host, matching its target` | A wrong or missing `Host` | Correct the client or the proxy |
| 403 | A class with access `internal` | It is closed to requests from outside. See `wasmkeep_admission_refused_total{reason="access"}`. | Call it from the front or from an actor, or [change the rule](../deploy/deploying.md#access-rules-and-configuration) |
| 403 | A database, a key-value shard, a queue or a workflow runner | They answer to actors only | Call them [from an actor](../connect/database.md) |
| 403 | A WebSocket that the front handed over | Your actor refused it, with a reason in the body | See your actor's own check |
| 403 | A call between nodes | Its signature was used before | [Signature refusals](#signature-refusals) |
| 404 | `not found` | No such path under `/_wasmkeep/`, or a new name in a class with `existing` access | [Access rules](../reference/project-file.md) |
| 404 | `no such actor class` | The class is not deployed, or its name is wrong | `wasmkeep cluster status` shows the version |
| 408 | A file upload link | Nothing arrived for 60 s, or it was slower than 16 KiB/s after the first 30 s, or it ended more than an hour after the link expired | Send steadily, with a new link ([files](../build/files.md#limits)) |
| 409 | A file upload link | Another upload of the same file is under way on this node | Wait until it has ended |
| 409 | `this node is draining` | The node takes no actors | Use another node, or [undrain it](cluster-operations.md#draining-a-node) |
| 409 | With `x-wasmkeep-holder` | Another node has the actor | The header names it |
| 409 | A workflow event, `finished` | The workflow has ended | [Workflows](../build/workflows.md) |
| 412 | `the file exists` | A write that must not replace a file | [Files](../build/files.md) |
| 413 | `request body too large` | A body over 16 MiB | Use a [file upload](../build/files.md) |
| 421 | `unknown host` | The `Host` belongs to no app of this node, or a client reused a connection for another app's host | Send the app's hostname, and see what the load balancer forwards ([node file](../reference/node-file.md)) |
| 421 | The metrics page | The name in `Host` is not allowed | Use the IP address, or give `--metrics-host NAME` |
| 429 | `actor overloaded` | The actor has 1,024 events waiting. See `wasmkeep_admission_refused_total{reason="overloaded"}` and `wasmkeep_mailbox_wait_seconds`. | Refuse work earlier, or [split the actor](../build/hot-actors.md) |
| 429 | `rate limit exceeded`, with `Retry-After` | The app's [own limit](../reference/project-file.md). See `wasmkeep_rate_limit_requests_total{outcome}`: `quota`, `capacity`. | Wait as long as `Retry-After` says |
| 431 | | The request line and headers are over 64 KiB, or over 100 fields | Mostly large cookies. Look with `curl -v`. |
| 507 | `the app is over its storage limit` | Its files are over `--max-app-blob-bytes`. In your code, a write of a large file fails with `quota-exceeded`. | Delete files, or raise it |

A client that sends no complete request head within 30 s is disconnected, often
without a status. A 400, 409 or any other code can also come from your own
actor.

## Node not ready

`/_wasmkeep/ready` answers `503 not ready`, and never says why. The reason is
the series of `wasmkeep_not_ready` that is 1. If the node stopped for good, it
is the last line of its log.

On a process with several apps, ask with the app's hostname
([monitoring](monitoring.md#a-process-serving-several-apps)).

**At start: wait.** These end by themselves, mostly within 15 to 20 s. If one
lasts, the bucket does not answer or refuses writes.

| Reason | What the node does |
| --- | --- |
| `checking that no other process runs with this node id` | Waits about 15 s |
| `this node holds no lease` | Writes its first lease |
| `cluster secret not loaded` | Reads the secret that signs calls between nodes |
| `cluster identity not published for a heartbeat period yet` | Shows its certificate to the others |
| `calls that other nodes sign now are still refused after the start` | Waits a second |
| `this node has not yet checked whether its app was deleted` | Reads the app's state |
| `disk not checked yet` | Looks at the free space, every 5 s |

**While it runs:**

| Reason | Cause | Do |
| --- | --- | --- |
| `shutting down` | A clean stop | Nothing |
| `bucket unreachable (node lease not renewed)` | The node could not write its lease for 8 s | Check the bucket and the network. See `wasmkeep_node_lease_failures_total` and `wasmkeep_bucket_requests_total{status="error"}`. |
| `disk almost full` | Less than 1 GiB free, or 5% of a smaller disk, at `--data-dir` | Free space or enlarge the disk. **Do not delete actor or witness files.** |
| `disk check stalled` | The disk does not answer | Check the file system of `--data-dir` |
| `cannot apply the deployed version` | | [A node cannot run the new version](#a-node-cannot-run-the-new-version) |
| `cannot open the app's secrets` | The node lacks the right key | Give [`--secrets-key`](../deploy/deploying.md#secrets-in-the-bucket). Meanwhile its actors go to other nodes. |
| `cannot serve the app's encrypted state` | The node lacks the key or a right on the bucket, or is too old | `wasmkeep cluster status` says which. **Give every node the key before you encrypt an app or change its key:** a node without it loses the unconfirmed writes of `batched` classes (`wasmkeep_sealed_writes_refused_total`). |
| `the app was deleted` | For good | [Deleting an app](cluster-operations.md#deleting-an-app) |

**The process stops, or does not start.** `serve` exits with these words:

| Reason | Cause | Do |
| --- | --- | --- |
| `another process runs with this node id` | Two processes share a node id | Stop one, or give each [its own id](cluster.md#give-every-node-its-own-id) |
| `another process wrote this node's lease while it started` | The same, or a late write of a process that was killed | Start it again. If it happens again, another process runs. |
| `this node was fenced` | The node could not renew its lease in time, or you ran `cluster fence` | Find why: the bucket, or a machine that stood still. A supervisor starts it again: `Restart=on-failure` in [systemd](../deploy/single-node.md). Without one, start it by hand. |
| `this node's lease was released by another process` | Another process with this id stopped | As for a shared id |
| `this node's lease object was deleted` | Somebody removed `nodes/<id>` | Do not delete it by hand. Start the node again. |
| `this node's lease is being removed by cluster forget` | A `cluster forget` did not finish | Run `wasmkeep cluster forget <node>` again, then start the node |
| `this node's lease object holds something this version cannot read` | Another object is under this id | Check the bucket prefix, and [the versions](upgrading.md) |
| `the bucket does not enforce conditional writes` | The bucket is not safe for a cluster | Use [another bucket](../deploy/buckets.md) |
| `a node of a WasmKeep version this one cannot run beside is live, or did not stop for sure` | A node is more than one minor version away, or did not stop cleanly | The log names it. [Upgrade one version at a time, or stop every node](upgrading.md). |
| `the app's upgrade floor is not one that this node's version serves, or is unreadable` | The app was finalized at a newer version, or its floor is too old, missing or damaged | Run `wasmkeep cluster upgrade status`, then [finish the upgrade](upgrading.md#versions-the-upgrade-floor-and-finalize) |
| ``the app's generation floor does not say `markers none`: ...`` | An old app was not prepared for this version | [Generation floor and upgrade refusals](cluster-operations.md#generation-floor-and-upgrade-refusals) |
| `the app's restore mark could not be read` | A newer version restored the app | Install that version. The log names the object. |
| `this node's witness store could not be compared with its lease, or not set aside as an older copy` | The disk hangs or refuses, after a start from an older copy | Check the disk, then start again: [A witness with an older disk](cluster-operations.md#a-witness-with-an-older-disk) |

## A node cannot run the new version

The node read a new deploy and cannot use it. It reports
`cannot apply the deployed version`, and the log line
`checking for a new deploy failed` says why. An outage of the bucket does not
cause this.

- **The deploy is broken:** deploy again, or
  [go back](../deploy/deploying.md#go-back-to-the-version-before) with
  `wasmkeep deploy --rollback`.
- **The node is too old for it:**
  [upgrade the nodes first](upgrading.md#upgrade-the-nodes-then-deploy-new-functions).
- **The node's disk or cache fails:** check both.

The node tries again by itself. You do not have to restart it.

## A node that refuses to start

The reason is on the last line of the log.

**Files with secrets.** The message has the command to run. Such a file must
belong to the server's user with mode `0600` or `0400`, or to another user (such
as root) with the server's group and mode `0640` or `0440`. For a secret mounted
by Kubernetes or Docker Swarm,
[set its mode there](../deploy/where-to-run.md#secret-files-in-a-container).

| Message | Cause | Do |
| --- | --- | --- |
| `other users can open it`, `its group can write it`, `its group can read it ... and it is the server's own file` | The mode of an `--env`, `--front-env` or `--connection` file. For a link, the mode of its target counts. A pipe or a file that is too large is refused too. | Change the mode |
| `<file> is readable by its group or others; it holds the secrets key` | The mode of the `--secrets-key` file | `chmod 600`. If root owns it and the server is not root: `0640`, with the server's group. |
| `<file>: not a secrets key (64 hex characters expected)` | A wrong or cut file | Use the file of `wasmkeep secrets new-key` |
| `<tenant>/<app> has secrets in the bucket: give --secrets-key FILE, or --no-secrets to run with --env only` | The app has secrets, and the node has no key | Give the key |
| `sealed with key <id>, which this node does not hold` | The wrong key | Give the right one, or both [during a key change](../deploy/deploying.md#change-the-secrets-key) |
| `<line>: expected NAME=value` | A wrong line in an `--env` file: one `NAME=value` per line, no `$VAR`, no control characters | Correct that line |

**Flags and versions:**

| Message | Do |
| --- | --- |
| `nodes talk over mutual TLS by default: give this node --cluster-listen and --cluster-advertise ...` | Add [both flags](cluster.md#encrypt-traffic-between-nodes) |
| `--access cannot be used with --app` | [Deploy the rules](../deploy/deploying.md#access-rules-and-configuration), and leave the flag out |
| `... with --app, the front comes with the app's deploy` | `wasmkeep deploy --front PATH` |
| `component cache I/O error at <path>` | Give `--cache-dir` a folder that the server can write. A relative path starts at the working directory, which systemd changes. A folder that others can write to is logged, and not used. |
| `--blob-links presigned: the start proof failed` | Use `auto`, or [correct the bucket](../deploy/buckets.md) |
| A node more than one minor version away | [Node not ready](#node-not-ready) |

**A warning, not a refusal:**
`this node cannot check whether <tenant>/<app> is encrypted in the bucket: permission denied`.
The node's credentials may not GET or LIST `formats/<tenant>/<app>/state-keys/`.
Give both rights before you [encrypt the app](../deploy/encrypting-an-app.md):
after that the node refuses it. `wasmkeep cluster diagnose --app` on the node
says which one is missing.

## A database that belongs to another actor

Every request to an actor answers `500 actor error`, and the log says
`database ... belongs to actor TENANT/CLASS/X, not TENANT/CLASS/Y: its history was copied or restored under another actor's name`.

**Cause:** somebody copied the objects of actor X under the name of actor Y in
the bucket. No WasmKeep command does that. X is not touched and goes on.

**Do:**

1. Move the copied objects out of Y's prefix in the bucket. Leave Y's own, if it
   had any.
2. Wait until Y sleeps, or drain its node. Y then starts again with its own
   history, or empty. Check it with `cluster verify --actor`.
3. **Look into the files `Y.db.replaced*` on the node before you delete them.**
   They may hold data that is nowhere else.

Removing Y's local files alone does not help. `actor delete` and `actor move` of
Y fail for the same reason.

## Signature refusals

Calls between nodes are signed. A signature is good for a minute, and once. A
refused call gives the client a `503` to retry, and the log says
`a signed hop refused` with the reason.

**Check the clocks first, on every node. Then look at
`wasmkeep cluster status`**: the sender may be fenced, or of an older version.

| Metric that rises | Meaning | Do |
| --- | --- | --- |
| `wasmkeep_signatures_before_start_total` | The call was signed before this node started. Normal for some seconds after a restart. | If it goes on, a clock is behind |
| `wasmkeep_signatures_refused_full_total{record}` | Too many calls in a minute: 500,000 `calls`, 50,000 `control`, 4,096 `ingress` | Limit the rate at the load balancer. See `wasmkeep_forwards_total`. |
| `wasmkeep_signatures_public_dropped_total` | Calls between nodes reach the public port | Give every node `--cluster-listen` and `--cluster-advertise` |
| `wasmkeep_node_hellos_total` | Nodes started | Nothing |

More is in the [security model](../reference/security.md).

## Memory stays high

After a peak, freed memory can stay with the process, to be used again. On Linux
with glibc a node gives it back once actors and sockets fell to half of the
peak, or to zero. It checks every 60 s (`--idle-memory-trim-secs`; 0 turns it
off), and also after it compiled a component. A steady load never starts this.

`--malloc-arena-max N` limits the memory pools of glibc. The default is the
number of cores, but at least 2 and at most 8. Fewer pools can keep less memory,
and can be slower. With `--malloc-arena-max 0`, the variable `MALLOC_ARENA_MAX`
counts:

```ini
[Service]
Environment=MALLOC_ARENA_MAX=8
```

Neither sets a limit on memory, and neither is measured on a cluster. To limit
memory, use fewer
[instances and sockets](../reference/socket-limits.md), and a limit of the
service.
