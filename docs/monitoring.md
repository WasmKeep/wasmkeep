# Monitoring

What a node tells you about itself: two health endpoints on the main port,
and Prometheus metrics on a port of their own.

Every metric, with its type and labels, is listed in the
[metrics reference](reference/metrics.md); what a status code or a readiness reason means,
and what to do about it, is in [Troubleshooting](troubleshooting.md).

## Health and readiness

| Path | Answers |
| --- | --- |
| `GET /_wasmkeep/health` | `200 ok` while the process accepts requests. |
| `GET /_wasmkeep/ready` | `200 ready` when the node should get traffic; `503 not ready` otherwise. |

A node is not ready once it starts shutting down; in a cluster, until it
has checked that the bucket enforces conditional writes and that no other
process runs with its node id (for good if either fails: `serve` exits),
while it has not loaded the cluster secret or its node lease (the heartbeat,
[ADR 0020](adr/0020-one-lease-per-node.md)) is not valid, which takes the
bucket refusing or not answering its writes for the lease's ttl minus its
safety margin (8 s by default; calls and durable writes would fail); until a
node following its app (`serve --app`) has checked, with its lease valid,
that the app was not deleted (a bucket round trip after its first lease
write and after a lapse: it could not acquire an actor before that); and when the
disk holding `--data-dir` has less than 1 GiB free (or 5% of a smaller
disk), sampled every 5 s off the request path. The public answer gives no
reason (the port faces clients); `wasmkeep_not_ready{reason}` at 1 on the
metrics page does.

A process serving several apps, or apps by hostname, from a node file
(`serve --node-file`) listens on its public port only once
every app's first start, that check included, has returned: until then a
connection is refused, as by a stopped node, so a balancer or a client
tries another node at once. An app that takes longer holds the others up for
10 s after the first of them started, at most; from then on, and while an app's runtime
is started again later, its hostnames answer `503` with `Retry-After`. The cluster port and
the metrics page open with the first app that has started. A node of one app
(`serve --app` with `--node-id`) likewise listens on its public port once it has looked whether the
app was deleted, or 10 s after its start.

A node that stops for good says why in the same words in that reason and
at the start of `serve`'s exit line, followed there by the details:

| Reason | What it found |
| --- | --- |
| `another process runs with this node id` | another process writes this node id |
| `another process wrote this node's lease while it started` | at start only: another process with this node id runs, or a write of the one before, which was killed, arrived late. The next start checks again; act only if it ends the same way ([what to do](troubleshooting.md#node-not-ready)) |
| `this node was fenced` | a peer fenced its lease after it stopped renewing, or an operator ran `wasmkeep cluster fence`; at start, a first lease write that got no answer and was fenced before the node confirmed it |
| `this node's lease was released by another process` | another process stopped cleanly under this id |
| `this node's lease object was deleted` | its `nodes/<id>` object was removed |
| `this node's lease object holds something this version cannot read` | an unreadable object under this id |
| `this node's lease is being removed by cluster forget` | the mark of a `wasmkeep cluster forget` under this id that the command did not remove |
| `the bucket does not enforce conditional writes` | the bucket check at start failed |
| `the app's restore mark could not be read` | what the last restore of the app left in the bucket is nothing this version can read; a newer one may have written it |
| `this node's witness store could not be compared with its lease, or not set aside as an older copy` | the disk refused the move or did not answer within 10 s, or the store was closed before that; the log says which ([what to do](cluster-operations.md#a-witness-with-an-older-disk)) |
| `the app's upgrade floor is not one that this node's version serves, or is unreadable` | the app's upgrade floor (`formats/<tenant>/<app>/floor`, written by a finalized upgrade) names a newer minor version than this binary, or cannot be read; or the app has actors in the bucket or registered nodes and its floor is missing or too old; the node does not start |
| `a node of a WasmKeep version this one cannot run beside is live, or did not stop for sure` | a live node of the app more than one minor version away; or, over an upgrade floor more than one below this binary, a node of another version that is live or did not stop cleanly ([upgrading](cluster-upgrades.md#versions-the-upgrade-floor-and-finalize)); the node does not start |
| ``the app's generation floor does not say `markers none`: ...`` | [check the generation floor](cluster-operations.md#generation-floor-and-upgrade-refusals); the node does not start |

Point load balancers at `/_wasmkeep/ready`, and use `/_wasmkeep/health` for
"restart it if it stops answering".

### A process serving several apps

Readiness is asked with an app's hostname, and reports that app's
runtime: 503 while it starts again after a verdict. `/_wasmkeep/health` is the
process's. **An app that does not start leaves the process and the other
apps healthy**: `wasmkeep_app_up` is 0 for it, whether or not it has a
hostname to ask, and the log says why. So one read of the metrics page tells
about every app of a node: all run if each `wasmkeep_app_up` is 1, and all
are ready if `wasmkeep_ready` is 1 too. The metrics page has one `wasmkeep_info` per app's node; app
series (`wasmkeep_events_total`, `wasmkeep_front_requests_total`, ...)
carry each app's `tenant` and `app`; the process's gauges (residents,
WebSockets, the socket budget) are summed over its apps; and
`wasmkeep_budget_share_part` and `wasmkeep_budget_share_in_use` show each
app's part of the shared budgets.

## Open files

Every resident actor holds three open files (its database, write-ahead log
and shared-memory index), every connection one. At start, `wasmkeep serve`
raises its soft open-files limit to the hard limit, then caps connections,
resident actors and socket sessions to an admission estimate, logging requested
and effective values when that lowers them. Each socket session is charged
two descriptors, covering both sides of a relay; 256 descriptors are reserved
for listeners and other host activity. Bucket and outbound HTTP pools are not
all bounded by these caps, so monitor actual FD usage as well.
With a cluster listener (`--cluster-listen`), its connections (up to
1,024) are counted first.
Give the process a generous limit (`LimitNOFILE=65536` in the systemd unit,
or `ulimit -n`) to serve many actors at once.

Socket gauges distinguish owned sockets (`wasmkeep_websockets_open`) from
process sessions (`wasmkeep_socket_sessions`, including relays and opening
upgrades). `wasmkeep_socket_limit_requested` and
`wasmkeep_socket_limit_effective` show process ceilings;
`wasmkeep_socket_actor_limit_requested` and
`wasmkeep_socket_actor_limit_effective` show actor ceilings. A difference
means the requested capacity cannot all be admitted. Capacity refusals count
in `wasmkeep_admission_refused_total{reason="capacity"}`; a WebSocket upgrade over a
socket limit returns 503 with `Retry-After: 5`. See [CLI options and tuning](reference/socket-limits.md).

Bytes queued toward slow clients are bounded per socket (4 MiB), per app
and per process (`--max-queued-bytes-per-node`, 1 GiB by default).
`wasmkeep_socket_queued_bytes` against `wasmkeep_socket_queued_bytes_limit`
shows how close the process is; past a ceiling an actor's `send` reports
backpressure, counted in `wasmkeep_socket_queue_refused_total{scope}`
(`socket`, `client`, `app`, `process`, `channel`). A steady `client` rate
means one address reads slowly on many sockets (each address holds an
eighth of its app's bytes); a steady `app` or `process` rate means slow
readers hold the node's allowance: find the rooms whose edges close with
4802, or raise the ceiling if memory allows
([queued bytes](reference/socket-limits.md#queued-bytes)).

Channel sockets ([ADR 0050](adr/0050-channels-several-actors-over-one-websocket.md))
show in `wasmkeep_channel_sockets` and `wasmkeep_channels{leg}` (`local`:
the actor is on this node; `relayed`: one connection to its owner each).
`wasmkeep_channel_subscribes_total{outcome}` says how subscribes end:
`open`; `refused` (by the front or the actor); `path` (a path the socket
may not name, refused before the front ran); `duplicate` (the socket
already has a channel on that actor); `rate` (the app's rate limits);
`capacity` (a socket, node or app ceiling); `unavailable` (draining, the
actor or its owner unavailable); `cancelled` (the client unsubscribed
before the open finished). `wasmkeep_channel_closes_total{reason}` counts
open channels that ended: `client`, `actor`, `moved` (1012), `stalled` (no
credit for 60 s with messages waiting), `credit` (the client sent past
its window), `slow` (a relayed channel's buffer overflowed), `budget` (a
relayed channel's buffer met a shared queued-byte ceiling: the node is
short of room, not the client slow) and `socket` (the channel socket
ended). A rising `stalled` or `slow` means clients that
stop reading one channel; a rising `credit` a client library that does
not respect its windows. `wasmkeep_channel_socket_closes_total{reason}`:
`protocol` (a malformed frame), `control` (a flood of control frames),
`idle`, `going` (a drain, a redeploy of the front, a stop) and
`transport`. `wasmkeep_channel_handshakes_total{outcome}` with many `off`
means clients offer channels to a node that has them turned off.

The resident cap includes actors still closing their databases and blocking
database work left by a cancelled event. An address without a mailbox
(including a hibernated or failed-over actor) waits up to 250 ms for an idle
actor's resources to close. If capacity remains full, its request receives
`503 Service Unavailable` with `Retry-After: 1`. Registered mailboxes can
still receive events, subject to their own queue limit (`429`). Relaying
to another owner does not take a local actor slot when the owner is known
(learned in the last second, or read from the actor's ownership record within the
admission wait); otherwise the request goes through local admission.
Clients should honor the retry delay and bound their retries.

Alarms refused by admission use exponential backoff with jitter: a delay
between half and all of a ceiling that starts at 100 ms and reaches 5 s.
The retry counter below makes sustained admission pressure observable.
WebSocket messages retain their frame while waiting up to the event wall
limit; close callbacks remain pending through capacity or queue pressure.
Waiting socket opens, messages and close callbacks give way to requests,
calls and alarms
(which wait 250 ms), and get at least one freed slot in four while both
wait, so requests do not queue behind a storm of socket wakes until their
250 ms runs out.
Closing sockets keep counting against socket limits until cleanup ends.

This admission rule uses the startup budget; it is not a live count of all
process descriptors. Unrelated files and outbound connections still need
the budget's reserved headroom. The resident metric below counts registered
mailboxes, so it can briefly fall before retiring resources release capacity.

## Memory

Each resident actor costs about 250 KB for Rust and 740 KB for TypeScript
on QuickJS ([benchmarks](benchmarks.md)); `wasmkeep_actors_resident` times
that, plus the compiled classes, is roughly the process's resident memory.
These small-actor estimates do not include a large room's sockets, replay
buffers or allocator high-water mark. Zero resident actors does not imply
that RSS returns to its startup value. See
[room memory and capacity limits](reference/socket-limits.md#room-memory-after-clients-leave).

On Linux/glibc, `serve --idle-memory-trim-secs 60` (the default) samples
resident actors plus sockets in use once a minute. It tracks the process's
sampled peak since the last trim and asks glibc to return unused pages when
activity falls to at most half that peak, or is zero. Shared resident and
socket budgets cover all apps. Attempts run on a blocking worker, are
serialized across the process, and have a minimum 60-second cooldown from
completion. Each actual trim resets the peak, even if no pages are released.
Steady nonzero activity never triggers a trim just because time passes.
`--idle-memory-trim-secs 0` disables maintenance; other platforms do not run
it. Sampling can miss peaks between checks. New work can race the check;
glibc is thread-safe but can contend with allocations for arena locks.

- `wasmkeep_allocator_trim_seconds`: process-wide histogram of time spent
  in each actual `malloc_trim(0)` call, in seconds.
- `wasmkeep_allocator_trims_total{released="true|false"}`: process-wide
  counter of actual calls, split by whether glibc reported releasing pages.
  Skipped checks (busy, cooldown or lock contention) do not increment either
  metric. A true result reports no byte count or RSS guarantee.

This build does not export `process_resident_memory_bytes` on `/metrics`.
The room harness records that missing series as `null`. On Linux, collect
RSS from `cat /proc/$pid/status` and `cat /proc/$pid/smaps_rollup` alongside
`wasmkeep_actors_resident`, `wasmkeep_socket_sessions`,
`wasmkeep_websockets_open`, wakes and hibernations. Full
`cat /proc/$pid/smaps` is needed to separate mappings: secondary glibc
heaps are anonymous mappings, not the region labelled `[heap]`.

On Linux, `wasmkeep serve` and `wasmkeep dev` turn transparent huge pages
off for their own process. Where the kernel sets them to `always` (some
desktop and tuned distributions do; most servers use `madvise`), each
actor's memory would otherwise sit on 2 MiB pages it mostly does not
use: on one such machine, a Rust actor measured 577 KB instead of 250 KB,
with no gain in CPU or latency. To check a running node:

```bash
cat /sys/kernel/mm/transparent_hugepage/enabled   # the kernel's setting
pid=$(pidof wasmkeep)
grep THP_enabled /proc/$pid/status                 # 0: off for WasmKeep
```

`--transparent-huge-pages system` keeps the kernel's setting instead. If
the process cannot turn them off, it logs a warning and carries on.

## Metrics

```bash
wasmkeep serve ... --metrics-listen 127.0.0.1:9100
curl 127.0.0.1:9100/metrics
```

Off by default. The page names classes and counts events, so bind it to
loopback or a private address that only your Prometheus reaches.

The listener answers a request only when its `Host` names it the way a
scraper does; any other gets 421. This stops a web page from pointing a
name of its own at the listener and reading the page from a browser.
Answered:

- an IP address, any address and port (the listener may be bound to
  `0.0.0.0` or reached through a mapped port), and `localhost` or a name
  under it;
- a name given with `--metrics-host NAME` (repeatable; `[listen]
  metrics-hosts` in a [node file](reference/node-file.md)), for scrapers
  that name the node by a dotted host name such as `node1.internal`;
- when the listener is not bound to loopback, a single-label name such as
  a Compose service (`wasmkeep:9100`). A loopback listener refuses those:
  whoever answers for such a name on the network could point it at
  loopback.

A `Host` with user information (`user@host`), a missing one and two of
them are refused. Kubernetes pod discovery scrapes by IP address. Up to 16
scrapers are served at once; one has 10 s to send its request headers
(also between requests on a kept-alive connection), a write that waits
10 s for a scraper that stopped reading closes the connection, and a
connection lasts at most 60 s.

Labels are
the node's tenant and app, class names, event kinds and fixed reasons, never
actor names. Every series with a `class` label, and the front's counters
and histogram, also have `tenant` and `app`:
the app the node serves (`serve --app tenant/app`), or the implicit app
`default/default` for classes given on the command line.

A counter whose labels take a fixed set of values has every series on the
page from the node's start, at 0: `wasmkeep_failover_waits_total`,
`wasmkeep_bucket_requests_total` (every operation, status and family,
`error` included), `wasmkeep_admission_refused_total`,
`wasmkeep_event_cuts_total`, `wasmkeep_forwards_total`,
`wasmkeep_signatures_refused_full_total`,
`wasmkeep_signatures_public_dropped_total`,
`wasmkeep_signatures_before_start_total`,
`wasmkeep_signatures_bad_total`,
`wasmkeep_websocket_owner_closes_total`,
`wasmkeep_websocket_sweep_unreadable_total`,
`wasmkeep_parked_releases_total`, `wasmkeep_plain_events_dropped_total`,
`wasmkeep_batched_waits_total`, `wasmkeep_gated_answers_unknown_total` and the front's two counters. The batched
metrics (`wasmkeep_segment_events`, `wasmkeep_segment_bytes`, `wasmkeep_unsent_age_seconds`,
`wasmkeep_flush_seconds`, `wasmkeep_upload_budget_bytes_in_use`) are on
every node's page; they stay empty while no class is batched (strict is
the default). So a
query or a rule can be checked against the page before anything
happened, and `increase()` counts the first event. Series with a `class`
label appear at that class's first event, and the front's histogram at
its first request.

| Metric | Type | What it tells you |
| --- | --- | --- |
| `wasmkeep_info{version,tenant,app,node}` | gauge | Always 1: the running version and the node's app, with `node` its node id in a cluster (no `node` label otherwise). Join on it to see which version each node runs, or to add the app to the series that do not carry it: `wasmkeep_actors_resident * on (instance) group_left (tenant, app, version) wasmkeep_info`. |
| `wasmkeep_app_up{tenant,app}`, `wasmkeep_app_start_failures_total{tenant,app}` | gauge, counter | Whether each app the process was given runs (1) or not (0), and how many of its starts failed. An app of a [node file](reference/node-file.md) whose start fails is missing from `wasmkeep_info` and does not make `wasmkeep_ready` 0: this is where it shows. |
| `wasmkeep_actors_resident` | gauge | Actors in memory now: capacity planning. |
| `wasmkeep_restored_actors_waiting` | gauge | Actors restored by `wasmkeep actor restore` that answer 503 on this node, for about 31 s, until no call they sent before can still start. |
| `wasmkeep_websockets_open` | gauge | Registered WebSockets, including pending close cleanup. |
| `wasmkeep_classes` | gauge | Classes served. |
| `wasmkeep_ready`, `wasmkeep_not_ready{reason}` | gauges | 1 when `/_wasmkeep/ready` answers 200. `wasmkeep_not_ready` has a series for every reason in the table above and the others a node gives (the cluster secret, the node lease, the disk, the deployed version, the app's secrets), always on the page: 1 for the reason the node is not ready, 0 for the others. Count not-ready nodes with `count(wasmkeep_not_ready == 1)`. |
| `wasmkeep_events_total{tenant,app,class,kind,outcome}` | counter | Events run; `kind` is `request`, `alarm`, `websocket` or `init`, `outcome` is `ok` or `failed` (trapped, cut, or a handler that returned an error). |
| `wasmkeep_mailbox_wait_seconds{tenant,app,class}` | histogram | Time from the accepted enqueue attempt to the start of a guest-event mailbox job; excludes capacity-admission retries. |
| `wasmkeep_mailbox_host_work_seconds{tenant,app,class,work}` | histogram | Exclusive host work inside the mailbox, including jobs with no guest event; fixed `work` categories below. |
| `wasmkeep_alarm_stale_hints_total{tenant,app,class}` | counter | Stale alarm hint clear attempts (including failures or deferred clears), not the number of index objects deleted. |
| `wasmkeep_alarm_deliveries_total{tenant,app,class,outcome}` | counter | Alarm deliveries an actor's mailbox ran, by how they ended: `ran` (`on-alarm` ran for the committed alarm), `stale` (the delivery's time no longer matched the committed alarm: cleared or moved since), `duplicate` (a stale time this actor's hold had already run, met again from the node's timer after a move: not cleared, the DELETE of its entry was sent when the alarm moved), `deferred` (not run now: another node owns the actor, a draining node handed it off, the bucket was unavailable, a required value is missing, the actor was not ready or its class is no longer served). `stale` over `ran` is how many extra deliveries each alarm round costs; see [alarm deliveries](#alarm-deliveries). |
| `wasmkeep_alarm_dropped_deliveries_total` | counter | Alarm deliveries the mailbox dropped before they answered (the actor failed to start, or the event stopped), rescheduled with the admission backoff (at most six in a row; then left to the next event or the sweep). |
| `wasmkeep_event_fuel{tenant,app,class,kind}` | histogram | Wasmtime fuel units consumed by each actor event, with the same kinds as event duration. Excludes host work. See [event work](#event-work-fuel). |
| `wasmkeep_event_duration_seconds{tenant,app,class,kind}` | histogram | Guest event execution, including awaited host calls: `fetch` (HTTP and actor calls), `alarm`, `websocket` (open/message/close), or `other` (initialization). Excludes post-event replication. |
| `wasmkeep_event_start_rule_wait_seconds{tenant,app,class}` | histogram | A batched event's boundary holding back the next event: capture, upload-budget wait and the event-start rule's upload wait. Recorded once per completed boundary, including failed ones; absent for strict holds. |
| `wasmkeep_event_cuts_total{reason}` | counter | Events the host stopped: `wall` (past the wall-clock limit), `lease` (this node lost the actor mid-event), `replica` (replication failed under a batched hold) or `stop` (the node was stopping). |
| `wasmkeep_cpu_budget_exceeded_total` | counter | Guest calls stopped for using their CPU budget. The budget counts the guest's own CPU time on Linux and macOS, not time spent in host calls or time the OS runs other threads in the middle of the guest's work: on a busy node an event is charged at most two epoch ticks (2 ms) beyond its CPU time. Time a hypervisor takes from the VM (steal) may be counted: the thread CPU clock leaves it out only where the guest kernel accounts steal apart (`CONFIG_PARAVIRT_TIME_ACCOUNTING`). |
| `wasmkeep_instantiate_seconds` | histogram | Creating an actor's instance: the wake cost. |
| `wasmkeep_wakes_total`, `wasmkeep_hibernations_total` | counters | Actor instances created (first request or wake) and dropped (hibernated, evicted, discarded after a trap, replaced by a new version, shut down): is the idle timeout right? |
| `wasmkeep_forwards_total{kind}` | counter | Requests (`request`), sockets (`websocket`) and calls (`call`) sent to the node owning the actor: placement efficiency. Counts each time one is sent: one that a former owner refused and that went on to the new one counts twice. |
| `wasmkeep_placements_total{tenant,app,kind,outcome}` | counter | Wake-ups of an actor nobody held that this node sent to a lighter node ([placement at wake-up](#placement-at-wake-up)), by `kind` (`request`, `call`) and how the hop ended: `placed` (an answer came back, returned as it is), `refused` (the node did not take it: run here), `unsent` (never read: run here), `failed` (it may have run there: a 503 or `failed`). |
| `wasmkeep_placements_received_total{tenant,app,outcome}` | counter | Placed wake-ups this node received: `acquired` (it ran here), `fuller` (this node's own count said it was not the lighter one), `returned` (it had just placed one on the sender), `apart` (this node holds the actor's companion: a room's pusher, say), `refused` (any other reason: draining, a move, no slot, another holder, an invalid mark). |
| `wasmkeep_placement_kept_total{tenant,app,reason}` | counter | Placeable wake-ups this node kept: `floor` (under a fifth of its room), `band` (not 25% fuller than the lighter candidate), `budget` (its share of the candidate's gap spent for that heartbeat), `no_candidate` (no fresh node of the app announcing `place`), `unsigned` (the hop could not carry its proof). |
| `wasmkeep_placement_apart_total{tenant,app,outcome}` | counter | Wake-ups of an actor kept apart from a companion (a room and its pusher by default, [ADR 0041, amendment](adr/0041-placement-at-wake-up.md#amendment-2026-11-22-keeping-a-room-and-its-pusher-apart)) on the node holding that companion: `sent` (to another node, as a drain sends it), `alone` (no other node could take it: woken here). `alone` rising on a cluster of several nodes means the others are draining or suspected. |
| `wasmkeep_state_keys_denied{tenant,app}` | gauge | 1 while this node's credentials may not read whether the app's state is encrypted in the bucket ([ADR 0051](adr/0051-actor-state-encrypted-in-the-bucket.md)). Check with `wasmkeep cluster diagnose --app`. An app that was never encrypted is served as before; an encrypted one is refused by this node. Absent until the first denied read. Do: give the credentials GET and LIST on `formats/TENANT/APP/state-keys/`. |
| `wasmkeep_resealing{tenant,app}` | gauge | 1 while this node seals an app's old history again, after its state was encrypted or its data key rotated ([ADR 0051](adr/0051-actor-state-encrypted-in-the-bucket.md)). Only of an app that you encrypted |
| `wasmkeep_reseal_actors{tenant,app,state}` | gauge | The actors it is not done with: `waiting`, `collecting` (their old objects go after the retention window) and `stuck`. If `stuck` stays above 0, the log says why for each actor. |
| `wasmkeep_resealed_actors_total{tenant,app,outcome}` | counter | Actors looked at for it, by outcome |
| `wasmkeep_ownership_anchors_total{tenant,app,outcome}` | counter | Ownership records written once more before the actor ran: a hold before this one was lost, and an upload of it may still land. After `failed` the event is not run (`503`) and another node may take the actor: a lasting increase says that the bucket refuses writes |
| `wasmkeep_unproven_actors{tenant,app,state}` | gauge | Sleeping actors that a backup marks as provisional, since their record does not say yet what their history is. One node of the app has it say so, every half hour, up to 500 actors at a time. `waiting`: still to be looked at or taken. `witness`: the next wake of the actor settles it. `stuck`: its restore failed, the log says why, and it is tried again a day later. Not counted, so `waiting` at 0 does not say that no actor is provisional: one with a name so long that its key has only a hash, one without an ownership record, and one whose last node is gone but may still have its lease, which a later round takes. `backup create` counts them all. That node keeps a local copy of each actor that it took, and takes no more while its disk has less than 5 GiB free, or less than 10% if that is more: the log says so once |
| `wasmkeep_proved_actors_total{tenant,app,outcome}` | counter | Actors taken for it, by outcome |
| `wasmkeep_restore_late_objects_total{tenant,app}` | counter | Uploads that landed after their hold had ended and are not of the history that the actor's ownership record names, left out as the actor was restored, once per restore. No acknowledged write is in them, and nothing is to be done: they stay until a collection passes them |
| `wasmkeep_restore_left_out_objects_total{tenant,app}` | counter | Objects that an encrypted app takes no more, left out as an actor was restored: they came after `--finish`, from a machine whose clock had stood still or from somebody who may write to the bucket. Any increase: the log names the actor and the object; `wasmkeep cluster verify` finds them all |
| `wasmkeep_sealed_writes_refused_total{tenant,app}` | counter | Writes of an app's actors that this node did not send, because the app's state is, or may be, encrypted in the bucket and this node may not write it ([ADR 0051](adr/0051-actor-state-encrypted-in-the-bucket.md)): it was encrypted while the node held actors, under a key the node cannot open, or what says how it is encrypted is wrong. A strict write got an error. A batched class lost the writes it had not been told were kept. Absent until the first. Any increase: `wasmkeep cluster status` says why, with the secrets key that is missing, and the node's log has an ERROR line that names the app, at most one every 10 s. |
| `wasmkeep_placement_spread_total{tenant,app,outcome}` | counter | Wake-ups of a big room's edge nobody held, spread over the live nodes ([ADR 0040, section 14](adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#14-edges-spread-over-the-nodes-amended-2026-11-22)): `sent` (to its rendezvous choice, as a drain sends it), `here` (this node is the choice, or no other node could take it), `home` (a WebSocket upgrade found nobody holding it and its home took it, so the socket was relayed there), `home_failed` (that take was refused or failed: woken here). |
| `wasmkeep_placement_fill{tenant,app,kind}` | gauge | This node id's fill in thousandths (`residents`, `sockets`), as of its last heartbeat. |
| `wasmkeep_rebalance_misplaced{tenant,app}` | gauge | The spread actors (a big room's edges) this node holds whose home is another node ([edges return home](adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#14-edges-spread-over-the-nodes-amended-2026-11-22)), counted whether or not the rebalance may run (it is off: not published). Also on the heartbeat's load line as `misplaced=<n>`, which a node with `--no-rebalance` leaves out. 0 on every node once a restart has settled. |
| `wasmkeep_rebalance_moves_total{tenant,app,outcome}` | counter | Moves of a spread actor to its home that ended: `moved`, `taken_elsewhere` (another node took it first), `busy` (not done for a cause of this node's: a socket still closing, the release pending, the actor no longer held here; or the home answered the take `503` or refused this node's handshake for the take's 2 s of retries, which backs it off without suspecting it; that actor is tried again after 10 s, doubling up to 160 s), `failed` (the home refused the take or did not answer; that home is left out for 10 s, doubling on each failure in a row). |
| `wasmkeep_rebalance_sockets_closed_total{tenant,app}` | counter | Sockets those moves closed with 1012; their clients reconnect. A move starts while the period's budget of 500 (per app, per node) is not spent, so a period can go over by one edge's sockets; the next one starts that much short. |
| `wasmkeep_rebalance_paused{tenant,app,reason}` | gauge | 1 for the reason the rebalance is paused on this node, 0 for the others: `off` (`--no-rebalance` or `--no-placement`), `draining` (a node is asked to drain), `not_serving` (a live node shows another state than `serving`), `versions` (two minor versions are live), `lease` (this node's lease is not valid). All 0: it runs. |
| `wasmkeep_load_moves_started_total{tenant,app}` | counter | Running actors this node started moving to a lighter node because it stayed above its app's fill for 300 s (`--rebalance-by-load`, off by default, [ADR 0057](adr/0057-moving-running-actors-by-load.md)). At most one per 3 s per node, two in flight with the rebalance's moves home. |
| `wasmkeep_load_moves_total{tenant,app,outcome}` | counter | Moves by load that ended: `moved`, `taken_elsewhere`, `busy` (not done for a cause of this node's, or the actor's event started; tried again after a backoff), `failed` (the target refused the take or did not answer, or the actor was deleted meanwhile). |
| `wasmkeep_load_moves_kept_total{tenant,app,reason}` | counter | Passes above in which something was held back, each reason once per pass: `rate`, `in_flight` (the limits; `in_flight` too when the moves under way leave the node nothing more to give), `sockets` (the period's socket budget spent, or an actor with more than 100 sockets), `no_target` (no lighter node with room), `share` (the lighter nodes' shares spent for their heartbeat), `rest` (taken within 600 s), `young` (resident under 300 s), `event` (an event runs or waits), `held` (another move, a take, a restore, a delete or a move request on it, parked, or backed off), `pool` (no target has a claim on a pool total the class uses). `no_target` or `share` rising steadily: the node stays above with nowhere to send. |
| `wasmkeep_load_moves_paused{tenant,app,reason}` | gauge | 1 for the reason moves by load are paused: the rebalance's five, `unknown` (a live node's load is too old to judge, or this node has no room figure) and `homing` (a move home goes first). |
| `wasmkeep_load_moves_above_seconds{tenant,app}` | gauge | For how long this node has been above its app's fill, in seconds; 0 when it is not. Also on the heartbeat's load line as `above=<n>` (`-` while unknown), written only with the setting on. |
| `wasmkeep_load_moves_sockets_closed_total{tenant,app}` | counter | Sockets moves by load closed with 1012; their clients reconnect. Shares the rebalance's budget of 500 per period. |
| `wasmkeep_failover_waits_total{kind,outcome}` | counter | Requests (`request`) and WebSocket upgrades (`websocket`) for an actor whose node was dead or stopping that this node kept until the actor could be taken over, instead of answering 503 at once ([what a caller sees when a node dies](cluster.md#when-a-node-dies-what-a-caller-sees)), by how the wait ended: `served` (this node took the actor and answered), `forwarded` (another node took it first; sent there once), `owner_alive` (the owner wrote its lease again or restarted; sent to it as usual), `expired` (the wait ran out: 503), `shutdown` and `lease_lost` (this node began to stop, or its own lease ran out: 503), `left` (the client closed its connection: never run), `answered_other` (asked for the actor here and answered otherwise: the node full, the takeover failed, an access rule; or the client left during that try). `over_cap` counts requests that would have been kept and got the 503 at once because the node already kept a quarter of its connection limit, or 64 for that actor. `expired` rising when a node dies: the wait is shorter than the takeover (`--failover-wait-secs`), or no node could fence the dead one. |
| `wasmkeep_durable_write_seconds` | histogram | `exec-durable` until durable: the bucket's health as actors feel it. In a `gated` class it returns at the commit on this node, so this shows only that; the wait for the bucket is in `wasmkeep_gated_answer_wait_seconds`. |
| `wasmkeep_requests_abandoned_total` | counter | Requests and actor calls not run because their sender had gone while they waited in the actor's queue (behind a long event, or a takeover's restore): a client that closed its connection, or a caller whose call timed out. Nobody would get the answer, and nothing they would have written was acknowledged. A request that has started runs to its end. Seen only for a request received whole (no body, or one that arrived in the server's first read, about 8 KiB): one whose body is still streaming (larger, chunked, or waiting for `100 Continue`) runs as before. |
| `wasmkeep_early_objects_total{outcome}` | counter | Objects of an actor's history that this node read while the actor's node was only suspected dead: each one `read`, then `used` by the restore here, or `dropped` (the actor went elsewhere, or the bucket shows another object by then). Many dropped and few used: the reads were for nothing, and cost requests. |
| `wasmkeep_restore_read_seconds` | histogram | One object (a segment or a snapshot) a restore read from the bucket, from its request to its last byte, resends included. A restore keeps up to 8 reads, and 32 MiB by their listed sizes, under way while it applies the objects in order (always at least one, however large); a node's restores together read at most 32 objects and 256 MiB at once, one read counting for at most 32 MiB. The time starts once a read has its share, so waiting for it is not counted, and reads overlap, so their sum can exceed the restore's time. A read is resent when the bucket leaves it unanswered for 5 s, when it takes longer than 5 s plus a second per megabyte read alongside it on the node (its own included), or when the bucket refuses it with an error a resend can get past (after a pause of half a second, then a second, without its share, then the wait for a share again: both are in this time); three tries at most. |
| `wasmkeep_clock_offset_milliseconds{to}` | gauge | How far this node's clock is ahead (behind: negative) of the bucket's (`to="bucket"`, by the dates of its answers) and of the middle of all nodes' clocks (`to="nodes"`), to about half a second. `WasmKeepClockOff` tells you of the second one beyond 1,500, more than two right clocks are measured apart: look at the machine's time service (`timedatectl`, `chronyc tracking`) and have it set the clock. If `bucket` is far and `nodes` is not, the bucket's clock is the wrong one. Absent while not known, as for a bucket whose answers have no date ([leases](protocols/leases.md#a-clock-that-is-off)). |
| `wasmkeep_restore_part_seconds{part}` | histogram | What a restore is made of: `tail` (what the actor's witness held was brought to the bucket first; `peer-held` classes only), `list` (each listing of the actor's history; a takeover with a tail lists once more in its `tail`), `read` (the objects read and applied; those read early cost nothing here), and `whole` (a restore that succeeded, all of it). An actor whose history is long has a long `list`: it grows with the writes of the history kept (`--history-retention-secs`), not with the size of the database. |
| `wasmkeep_takeover_seconds{step}` | histogram | After a node died: how long after its actors were free (15 s after its last lease write) this node had fenced it (`fenced`, once for each dead node, by the node that wrote the fence), and took each actor (`taken`). An actor is taken when somebody asks for it, so a long `taken` may be a quiet actor and no fault. What comes before is the lease and its grace, and is no part of it. |
| `wasmkeep_restore_failures_total` | counter | Restores of an actor from the bucket that did not complete, whatever the reason: a read that failed three times, the bucket refusing, the deadline of its reads (30 s, plus a second per megabyte and a second per eight objects of what it reads, counting the time it waits for the bucket to give it the next object: not the listing, local disk work, waiting for a turn among the node's other restores, or the seconds those restores' bytes in flight add to a read's limit), a history that cannot be restored, or a local file error. A restore that fails before its database is complete leaves the node's files as they were; one that fails putting the complete database in place (a local file error) has set the previous file aside, and the next restore reads the bucket again either way. For the bucket's reasons the request that woke the actor got a 503 with `Retry-After` and the next one restores again from a fresh listing; the log line `restore failed` names the actor and the reason. A few during a bucket incident are expected; steadily rising with a healthy bucket means actors that cannot be restored in their time (see `wasmkeep_restore_read_seconds`) or a damaged history. |
| `wasmkeep_listing_seconds` | histogram | One round of reads of the cluster's heartbeats (a listing, for a runtime's first), with the view and the peers' pins it refreshes: every heartbeat period, once for the process however many apps it serves ([ADR 0020](adr/0020-one-lease-per-node.md), amendment of 2026-12-18). Near the heartbeat horizon (10 s by default), peers' pins expire before the next listing renews them and handshakes between nodes are refused; fences run on a task of their own and are not counted. |
| `wasmkeep_heartbeat_read_milliseconds` | histogram | One read of a peer's heartbeat object, from its request to its body ([ADR 0020](adr/0020-one-lease-per-node.md), amendment of 2026-11-20). The reads of a round go out at once, each within a read attempt (2.67 s by default, at most a heartbeat period, at least 1 s); one that timed out counts at the attempt. This node's side of how late its peers' heartbeats reach it. |
| `wasmkeep_node_lease_write_milliseconds` | histogram | One write of this node's own heartbeat (its node lease), from its send to its answer; one that timed out counts at its attempt (2 s by default). The writer's side: compare a peer's writes with this node's reads. |
| `wasmkeep_heartbeat_age_milliseconds` | histogram | How old each peer's heartbeat was when this process applied it, by its clock (once per read, whichever of its apps made it; the process's own node ids are left out): the peer's heartbeat period (3 s), its write's latency, this node's read latency and the two clocks' difference. Each peer is trusted until its heartbeat is a horizon old (10 s by default). The 99th percentile nearing the horizon means a slow bucket is eating the margin: see which side is slow in the two histograms above. |
| `wasmkeep_heartbeat_read_failures_total` | counter | Reads of a peer's heartbeat that failed or timed out. That peer stays as last read, trusted until its own horizon and no longer; the next round reads it again. |
| `wasmkeep_heartbeat_early_reads_total` | counter | Peers' heartbeats read before the next round because the trust in them would have ended before that round could land. Zero on a healthy bucket; rising, the bucket's latency is close to what the horizon allows. |
| `wasmkeep_log_lines_dropped_total` | counter | Log lines the node could not queue or write. Check that the log reader is keeping up and the disk has space. |
| `wasmkeep_guest_log_lines_total`, `wasmkeep_guest_log_dropped_total` | counters | Lines actors printed that reached the log, and that were dropped over the rate ([what actors print](#what-actors-print)). |
| `wasmkeep_admission_refused_total{reason}` | counter | Requests, WebSocket upgrades and actor calls this node refused before their event ran, by `reason`: `access` (the class's access rule: an internal class reached from outside, 403, or a name an `existing` class does not let an outside request create, 404), `capacity` (no resident capacity, 503 with `Retry-After`, or a WebSocket over the socket limits), `overloaded` (the actor's queue was full: 429 for requests and calls, 503 for a WebSocket upgrade), `unavailable` (the node cannot run the actor now, 503: a required value not set, the deployed version or the app's secrets not applied, the bucket not answering for the actor's ownership; on a WebSocket upgrade, an ownership record that cannot be read also answers 503 and is counted here, where a request gets a 500 and is not counted), `wrong_app` (a hop from another node, or a forwarded request, that names another app than this node's, 503 "not this app's node", or no app at all, as a node of an older version sends; [ADR 0022](adr/0022-app-owned-state-and-the-one-time-migration.md)), and `moving` (a WebSocket upgrade for an actor whose sockets a move or a drain's hand-over is closing on this node, 503 "actor moving; reconnect" with `Retry-After: 1`; [ADR 0040, section 14](adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#amendment-2026-11-26-edges-return-home)). A 503 while an actor's ownership changes hands between nodes is not a refusal and is not counted. All six series are always on the page. Each refusal is counted once, by the node that answered it: one forwarded to the actor's node is counted there. Alarms are not counted here (`wasmkeep_alarm_admission_retries_total`). `capacity` rising: more actors awake at once than the node holds (see [open files](#open-files) and [memory](#memory)); `access` rising: clients or links aimed at actors they may not reach; `wrong_app` rising: nodes of two apps (or of two versions) on one cluster port, or a front door sending one app's traffic to another app's nodes; `moving` rising: clients reconnecting during moves and drains, which a rolling restart or the rebalance causes. |
| `wasmkeep_admission_unavailable_total{cause}` | counter | Of the `unavailable` refusals of requests and actor calls ("this node cannot run the actor now", 503), why, by `cause`: `unconfigured` (a required value not set), `existence` (an `existing` class's existence check did not answer), `ownership` (ownership not settled now: the bucket, this node's lease, a record being removed after a delete, a cooldown), `refused` (the app's actors refused on this node: its secrets, a deleted app, an ownership format live nodes lack), `deploy` (the actor ran a newer deploy than this node), `activation` (its activation was cut), `restored` (it was [restored a moment ago](actor-data-access.md#while-a-restored-actor-waits) and waits before it runs again), `late` (another node's call sent more than 30 s ago, or a call by an actor this node lost meanwhile: not run). Seven more count calls that did not run (`stopping`, `init`) or whose event ran and ended with no answer (`cut`, `trapped`, `no_response`, `panicked`, `interrupted`): the [metrics reference](reference/metrics.md) says what each means. All fifteen series are always on the page. Each is logged at WARN with the actor, the cause and why: the first of each cause in a minute, then one line with how many more. |
| `wasmkeep_asset_requests_total{tenant,app,outcome}` | counter | Host asset responses and fallbacks: `ok`, `not_modified`, `partial`, `redirect`, `spa`, `not_found`, `to_front`, `unavailable`. |
| `wasmkeep_asset_bytes_total{tenant,app,encoding}` | counter | Asset body bytes handed to the response stream, by `identity`, `br` or `gzip`; excludes HEAD and 304 bodies. |
| `wasmkeep_asset_cache_bytes{tenant,app}` | gauge | Verified content bytes retained on disk for this app. All apps share the process's `--assets-cache-bytes` ceiling and eviction order. |
| `wasmkeep_asset_fetches_total{tenant,app,outcome}` | counter | Content downloads: `ok`, `digest_mismatch`, `unavailable`. Digest mismatches require repairing the deploy's objects; unavailable contents return 503 with `Retry-After: 1`. |
| `wasmkeep_front_requests_total{tenant,app,outcome}` | counter | Requests the front ([ADR 0023](adr/0023-the-front.md)) received, by `outcome`: `ok` (it answered), `handoff` (it handed a WebSocket to an actor, [ADR 0027](adr/0027-sockets-through-the-front.md): its instance stopped and the host opened the socket, whatever the open's outcome), `busy` (every front slot was taken, or, briefly, the instance pool had none free: 503 with `Retry-After: 1`, and the front did not run), `unconfigured` (a value the front requires is not set, from the deploy's `--front-requires`, or the node cannot open the app's secrets: 503 with `Retry-After: 1`, the front did not run, and the missing names are in the node's log only), `cpu_budget` (past `--front-cpu-budget-ms`, 500), `wall` (past its 30 s wall, 500), `trap` (it trapped, or a host call failed and it did not handle the error, 500), `no_response` (it ended without an answer the node could send: it returned with none, answered an error, a `1xx` status or a broken hand-off, all 500) and `client_gone` (the client left before the end of its answer, which stopped the instance). A request is counted when its instance ends: one stopped while its response was streaming counts as `cpu_budget`, `wall` or `trap`, not `ok`, though the client already had a 200. Each failed request is also a WARN line in the node's log, with its `reason` (the outcome) and the error; a front that keeps failing logs the first 10 lines per reason each 60 s, then one line that says how many more it suppressed, so read the rate from this counter, not from the log. A client with its whole answer (its declared length, its trailers, or an answer without a body: `HEAD`, 204, 304) is not gone: the instance runs on, up to its wall, and counts when it ends. `busy` rising: raise `--max-front-requests`, or find what keeps front requests waiting (their calls). |
| `wasmkeep_front_request_seconds{tenant,app}` | histogram | How long front requests took, to the response's last byte. |
| `wasmkeep_front_cpu_seconds{tenant,app}` | histogram | Guest CPU time each front request was charged against `--front-cpu-budget-ms`, from its instantiation to its instance's end (a request whose client left first is not observed). A request stopped on its budget is charged about the budget. Compare with `wasmkeep_front_fuel` to tell a slower or busier machine (same fuel, more CPU) from more guest work (more fuel). |
| `wasmkeep_front_fuel{tenant,app}` | histogram | Wasmtime fuel units each front request consumed, instantiation included, when `RuntimeConfig::measure_fuel` is on. Like [`wasmkeep_event_fuel`](#event-work-fuel), it excludes host work and can undercount a trapped request. |
| `wasmkeep_front_slots_in_use` | gauge | Front requests running now, out of `--max-front-requests`. |
| `wasmkeep_front_calls_total{tenant,app,outcome}` | counter | `actors.call` from the front, by `outcome`: `ok` (the callee answered, whatever its status), `busy` (a quarter of the front's slots already waited on that actor: `failed("front busy: ...")`), `timeout` (5 s of the front's wall were left, or the actors' call limit passed) and `failed` (every other error: an invalid address, a callee that failed or was overloaded, a body too large). A call to another node is also counted in `wasmkeep_forwards_total{kind="call"}`. |
| `wasmkeep_connect_calls_total{tenant,app,binding,kind,outcome}` | counter | Connector calls ([ADR 0032](adr/0032-external-databases-and-brokers.md)), by `outcome`: `ok`, `error` (the server answered an error), `not_allowed`, `unavailable` (nothing was sent), `timeout`, `unknown_outcome` (a byte may have left; a call dropped because its event was stopped counts here) and `too_large`. `binding` is one the deployed version declares, or `_undeclared`. |
| `wasmkeep_connect_call_seconds{tenant,app,binding,kind}` | histogram | How long connector calls took, waiting for a connection included. |
| `wasmkeep_connect_pool_connections{tenant,app,binding,state}` | gauge | A binding's connections on this node: `idle`, `in_use`, `closing` (closed, its cancel not answered yet). At most `pool` together, twice that while a URL rotates. |
| `wasmkeep_connect_pool_wait_seconds{tenant,app,binding}` | histogram | How long connector calls waited for a connection. |
| `wasmkeep_connect_connects_total{tenant,app,binding,outcome}` | counter | Connections opened (`ok`) or not: `refused` (the connection allowlist), `tls`, `auth`, `failed`. Read it to see every node on a new URL during a rotation. |
| `wasmkeep_connect_errors_total{tenant,app,binding,kind,error}` | counter | Connector calls that failed, by the failure's kind (never its text): `not_allowed`, `unavailable`, `timeout`, `unknown_outcome`, `too_large`, `sql` (PostgreSQL or MySQL), `server` (Redis or NATS), `no_responders`, `jetstream`, `bucket`, `conflict`. Transactions' calls included. |
| `wasmkeep_connect_failovers_total{tenant,app,binding,change}` | counter | Changes of server a binding followed: `primary` (a new connection of a PostgreSQL, MySQL or Redis Sentinel binding went to another host than the last), `server` (the same for a NATS or Redis binding listing several servers), `topology` (a Redis cluster's map replaced by a different one), `moved` (a slot moved by a `MOVED` redirect). A `read-only` binding's standbys are not counted. A rise outside a planned failover: the database is flapping. |
| `wasmkeep_connect_breaker_state{tenant,app,binding}` | gauge | The binding's [circuit breaker](connect-postgres.md#when-the-server-is-down) on this node: 0 closed, 1 open (calls answer `unavailable("breaker open")` at once, nothing dialled), 2 half-open (one call through). Open after 5 failures in a row to reach the server, for 1 s doubling to 5 s; half-open once a call comes after the pause. 0 again when the binding's pool is replaced or closed. |
| `wasmkeep_connect_breaker_trips_total{tenant,app,binding}` | counter | Times the breaker opened, a failed half-open call included. A rise means the binding's server is not answering from this node. |
| `wasmkeep_connect_lent_connections{tenant,app,binding}` | gauge | PostgreSQL connections lent to open transactions across calls; at most `pool - 1` (all of a pool of 1). |
| `wasmkeep_connect_begin_wait_seconds{tenant,app,binding}` | histogram | How long `begin` waited for its connection, a refused one included. |
| `wasmkeep_connect_rollback_seconds{tenant,app,binding}` | histogram | How long the node took to finish a rollback of a PostgreSQL transaction across calls, including returning or closing its connection. Observed when the rollback routine completes: guest rollback, a dropped handle, event end, an idle transaction's timeout or closure. Revoking an idle transaction's binding closes its connection without sending `ROLLBACK` and is observed near 0. A statement interrupted by revocation, a broken or timed-out statement, and a refused `COMMIT` bypass the routine and are not observed; a refused `COMMIT` is excluded even when its reset succeeds and the connection is reused. `ROLLBACK` and its reset share a one-second bound, so values near 1 s indicate a slow rollback or reset followed by closing the connection. |
| `wasmkeep_connect_rollbacks_total{tenant,app,binding,reason}` | counter | Transactions rolled back: `rollback` (the guest's), `timeout` (its `transaction-timeout-ms` passed), `event_end` (its event ended or trapped with it open), `dropped` (its handle dropped), `commit_refused` (its `COMMIT` rolled back: refused by the server, or the transaction aborted by an earlier error), `broken` (a call on it broke, timed out or passed a cap, and its connection was closed), `closed` (open when the app's connections were closed: its tombstone, or the node stopping; or when a deploy changed the binding's `allow-connection`). `timeout` or `event_end` rising: code that leaves transactions open. |
| `wasmkeep_connect_pool_total{tenant,app,binding}` | gauge | A binding's [`pool-total`](connections.md#a-limit-for-the-whole-cluster-pool-total) in the version this node runs (ADR 0055). |
| `wasmkeep_connect_pool_claim{tenant,app,binding,state}` | gauge | This node's claim for a binding with a total: `confirmed` (its bound: the most it opens), `asked` (what its lease shows: the bound, or more while a raise is checked or calls close past a lowering) and `part` (what the equal split gives it). `part` above `confirmed` for longer than half a minute: a raise refused again and again, or a node that shows no claim. |
| `wasmkeep_connect_pool_claims_sum{tenant,app,binding}` | gauge | The sum of the claims that count, as of this node's last raise check. Compare with the total; `wasmkeep_connect_pool_connections` summed over the nodes is what the database sees. |
| `wasmkeep_connect_pool_raises_total{tenant,app,binding,outcome}` | counter | Raises of this node's claim, by `outcome`: `confirmed`, `refused` (the claims did not fit), `unknown` (a live node shows no claim). Raises follow membership changes and deploys, not traffic. |
| `wasmkeep_connect_no_share_total{tenant,app,binding}` | counter | Calls answered `unavailable("no pool share")`: the node's bound is 0 (it just started, its lease lapsed, or the total leaves it no part). Also counted in `wasmkeep_connect_calls_total{outcome="unavailable"}`. Steady on one node: the total is below what the nodes need. |
| `wasmkeep_alarm_admission_retries_total` | counter | Alarm deliveries rescheduled because resident capacity or an actor queue was full; no actor labels. |
| `wasmkeep_lease_reads_behind_total`, `wasmkeep_lease_reads_stale_total`, `wasmkeep_lease_reads_unpinned_total` | counters | The first counts older or superseded lease bodies read again when judging ownership. The second counts judgements refused after three reads fell behind, at least one older or superseded. Parallel reads can return a live lease and its fence with the same instance and date. The node retries the live read as usual and refuses ownership if all three reads fall behind. These crossings alone increment neither counter and are logged at debug level. Older or superseded bodies still produce warnings. Each kind has its own 10 s log limit. The third counter counts bodies replaced by the newest older one after no read confirmed them for ttl plus grace (a clock that ran ahead or stepped back). See [ADR 0020](adr/0020-one-lease-per-node.md#amendment-of-2026-11-24-lease-reads-and-the-upgrade-floor). |
| `wasmkeep_node_lease_removals_total{outcome}` | counter | What the removal of released node leases did on this node, the lowest-id live node of its app ([ADR 0020](adr/0020-one-lease-per-node.md#amendment-of-2026-11-27-released-leases-removed-by-the-live-nodes)), by `outcome`: `removed` (a `released` or `fenced` lease older than the removal period, a day by default, removed through the mark of `cluster forget`), `fenced` (a `live` lease not written for the removal period, fenced as a takeover fences it; a later round removes it), `ended` (a mark a removal left behind, deleted), `changed` (the lease was written since it was read: a node started under that id; left alone), `unfinished` (the delete of the mark got no answer; a later round ends it), `named` (kept: an ownership record names the node, or a record could not be read), `failed` (a request failed; the round stopped). Steady `named` means records of a stopped node wait for their actor's next request. `serve --no-lease-removal` turns the removal off. |
| `wasmkeep_node_lease_writes_total`, `wasmkeep_node_lease_failures_total` | counters | Writes of this node's lease (its heartbeat, [ADR 0020](adr/0020-one-lease-per-node.md)) that reached the bucket, and that failed or timed out. With the defaults (a write 2 s after the last acknowledged one, valid for 8 s, and a failed one tried again at once), after two that time out in a row the lease runs out unless the third is answered at once: the node reports not ready. A write that hangs is counted when it times out (2 s), so alert on the first increment. |
| `wasmkeep_node_lease_conflicts_total{found}` | counter | Writes of this node's lease that the bucket refused although the lease is still this process's, by what a read then found: `landed` (an earlier write had reached the bucket without its answer: no failure, and the lease counts from that write's date), `unchanged` (the version the write named: the bucket refused without cause, or the read was behind) and `older` (the read was behind, or the node's clock went back). The lease lasts no longer for the last two, and the next write, 0.5 s later, settles it. `older` counts as a failure too, and `unchanged` when the write before it had failed: one alone needs nothing done. `older` that repeats asks for a look at the clock. |
| `wasmkeep_node_fences_total` | counter | Fences this node wrote over a node that stopped renewing its lease (crashed, or cut off from the bucket). |
| `wasmkeep_node_hellos_total` | counter | Signed hellos from peers that just started; each makes this node list `nodes/` at once (at most one early listing per heartbeat period). |
| `wasmkeep_releases_after_lapse_total` | counter | Actors this node released while its own lease was not valid, the release landing although the lease writes did not: mostly after the lease ran out and before the lease task saw it (an event reached the actor, found its hold no longer valid and gave it up), also between the lease task's seeing the lapse and its ending the holds, and for a hold whose acquisition landed after the lapse. Another node may take those actors at once, without a fence. Counted on the node that released them, when the release was answered: one that landed with its reply lost is not, so read it as a lower bound. Its log warns at the first since the lease was last valid, and gives the count once the lease is valid again. See Failovers below. |
| `wasmkeep_bucket_connections` | gauge | HTTP/1 connections believed open across bucket lanes and overflow. |
| `wasmkeep_bucket_slow_connections_closed_total` | counter | Idle connections closed for slow answers. |
| `wasmkeep_bucket_first_byte_seconds` | histogram | Time from sending each HTTP attempt to receiving its headers. |
| `wasmkeep_bucket_requests_total{operation,status,family}` | counter | Requests this node made to the bucket: cost and errors, by what the key holds. See below. |
| `wasmkeep_failovers_total` | counter | Actors this node took over whose ownership record still named another node, freed because that node was fenced, released or replaced by a new process. See below. |
| `wasmkeep_history_collected_total` | counter | Objects of actors' history deleted from the bucket by garbage collection ([ADR 0012](adr/0012-bucket-garbage-collection.md)). |
| `wasmkeep_history_collect_failures_total` | counter | Garbage-collection passes that failed (a bucket error); the next snapshot tries again. Steadily rising: the bucket refuses deletes. |
| `wasmkeep_snapshot_upload_failures_total` | counter | Snapshot uploads that were not acknowledged: the node gave the upload up, which does not say the bucket lacks it (an attempt given up can still land later, and is then an ordinary snapshot). A periodic snapshot has one attempt (one call to the bucket client, which may send the request again within it after an error answer), given up after 5 s plus a second per megabyte of the database, 10 s at most. In a strict class the actor waits for it; a batched hold's periodic snapshot uploads off the mailbox, so its events are not held. One not acknowledged loses nothing and fails no event: the writes already uploaded are the history, and it is tried again once the actor has made one more write and 30 s have passed, then 8 writes later, then every 64 while it keeps failing (the node keeps these waits while an idle actor is out of memory; a node that takes the actor over, or one that restarted, tries at the actor's first event there). Until one succeeds, a restore of that actor replays more writes; a database the bucket cannot take within 10 s counts here at every try. An actor's first snapshot and the snapshot after a delete are sent again as a write is (an attempt is given up after 5 s plus a second per megabyte, the next one after twice that, three at most, the whole upload within 20 s plus that second per megabyte; the bucket client ends any single request after 30 s by default and does not send it again after that): the snapshot after a delete counts here and in `wasmkeep_history_collect_failures_total`, and does not delay the periodic one; an actor's first snapshot counts here, and its event fails. Steadily rising: the bucket refuses or stalls large uploads. |
| `wasmkeep_idle_snapshots_total{outcome}` | counter | Snapshots at the head taken when an actor hibernates or is evicted (never at a stop, a drain or a move), by `outcome`: `created` (uploaded and acknowledged), `existed` (already there), `failed` (not acknowledged: one short attempt, as a periodic snapshot's, also counted in `wasmkeep_snapshot_upload_failures_total`, not tried again and not delaying the periodic one), `refused` (the copy was not the head's database: a bug, and the actor is given up), `busy` (the node's 8 idle snapshots at once were all under way: none taken). Taken only by a hold under which an event ran and that wrote the head, with nothing in flight, no snapshot at the head yet and no failed periodic snapshot waiting to be tried again, once 8 writes were made since the last snapshot, or one for a database of 256 KiB or less, never above 64 MiB. Once one is created (or found there), the history below it is collected as after a periodic snapshot (`wasmkeep_history_collected_total`), honouring the retention window, before the actor's release ([ADR 0042](adr/0042-compacting-an-idle-actors-history.md)). `serve --no-idle-compaction` turns them off. |
| `wasmkeep_idle_compactions_total{outcome}` | counter | Idle passes, each a retention window (and the skew bound) after a release of a hold that wrote, run by the node that released the actor ([ADR 0042](adr/0042-compacting-an-idle-actors-history.md), section 3), by `outcome`: `done` (the record taken unchanged, the history below the snapshot at the head deleted, as far as the window allows, then released, nothing old enough left; its deletes count in `wasmkeep_history_collected_total`), `continued` (stopped at its 5 s deadline with objects left, or a bucket failure under a valid hold: another pass is queued 5 s later on the record this pass's release wrote, for the same snapshot, and so on until one is `done`: a large history counts one `continued` per pass), `stopped` (stopped with objects left and not continued: a request waiting for the actor, a drain, its hold ending, 3 passes in a row that deleted nothing, 1,000 passes in the chain, or its release not landing with its version (a pass whose release is retried in the background is counted when that retry ends: `continued` if it lands, `stopped` if the actor was taken first; a release that landed with its answer lost is read back and continues); what is left waits for the actor's next write and rest; steady `stopped` with no requests means histories too large for one pass's listing), `changed` (the record is not the one the release wrote: a wake, a move, an expiry or an app delete since; dropped), `nothing` (no snapshot of the released generation with its segment: nothing to compact from), `refused` (not compacted: the node draining, the app deleted, restoring or recreated since the node started, a class with `expire-after-idle`, or a passing obstacle still there after three retries after 5 s, 30 s and 180 s: the node at its resident limit or behind the deployed version, the bucket not answering), `busy` (the actor in use on this node when it was due: dropped; its next release after a write queues it again). `serve --no-idle-compaction` turns them off. |
| `wasmkeep_idle_sweep_total{outcome}` | counter | Recovery of lost first idle passes: `queued`, `held`, `compact`, `young`, `skipped`, `full`, `failed`. See the [metrics reference](reference/metrics.md) for each outcome. Persistent `full` indicates queue pressure; `failed` indicates bucket or record-read failures. This sweep cannot recover a read-only wake, a dead holder or a lost continuation chain. |
| `wasmkeep_idle_passes_dropped_total` | counter | Idle passes not remembered because the node's queue (100,000 actors per app) was full: those actors keep their leftovers until they next write and rest ([ADR 0042](adr/0042-compacting-an-idle-actors-history.md)). Any rise: more actors rest within a retention window than the queue holds. |
| `wasmkeep_signatures_refused_full_total{record}` | counter | Calls from other nodes refused because this node's record of used signatures (replay protection: 500,000 at once for `calls`, ordinary node calls; 50,000 for `control`, take and alarm hand-off calls, kept apart so a flood of other calls cannot block a drain or a move). The node logs such a refusal as a full record, apart from replays. Charged ingress proofs have their own 4,096-entry `ingress` record; exhaustion returns 503. Signed calls arriving on the public port are not counted here (see `wasmkeep_signatures_public_dropped_total`). Any rise: more signed traffic within the signature window than the corresponding record can hold. |
| `wasmkeep_signatures_public_dropped_total` | counter | With `--cluster-plaintext refuse`, signed calls arriving on the public port (refused anyway, as an outside client's) are recorded apart, in a 50,000-entry record the cluster port's checks only read, so that the same copy is not honoured there. Counts those not recorded because that record was full: nothing is refused for it, and the cluster port's mutual TLS alone keeps such a copy out. A rise means a lot of validly signed traffic on the public port: someone holds the cluster secret (`cluster/secret`, readable by anyone with bucket read access), or a peer sends node calls there by mistake. |
| `wasmkeep_signatures_before_start_total` | counter | Calls from other nodes refused (503, so the sender signs again) because they were signed before this node's runtime started, plus the allowed clock skew: the records of used signatures do not survive a restart. A few right after a start are expected; a steady rise means a peer's clock is behind this one's, or replays. |
| `wasmkeep_unverified_markers_refused_total` | counter | Actor requests and WebSocket upgrades refused with 503 by the take or alarm hand-off marker check, including on standalone nodes. Earlier signature refusals do not reach this check. |
| `wasmkeep_signatures_bad_total` | counter | Requests claiming to come from a node (an `x-wasmkeep-internal` header) whose signature did not hold: malformed, outside the minute either side of this node's clock, made with another secret, or made for another node id. Counted once per request, on the cluster port (refused with 503, logged as "a signed hop refused") and, when plain HTTP between nodes is accepted, on the public port too (logged at most once a minute per cause, served as a client's request unless a take or alarm hand-off marker is present), whatever the path, front paths included. Junk a client sends in that header on the public port counts here then; in refuse mode the public port counts nothing. Expected to stay at zero; a rise means a clock off by more than a minute, nodes of two clusters sharing addresses, or someone probing with forged headers. |
| `wasmkeep_websocket_owner_closes_total{reason}` | counter | WebSockets closed with 1012 because this node no longer owned their actor, by how it found out: `event` (a message or close on one of them found another node owning the actor, or this draining node sending it to a peer), `sweep` (the owner sweep found another node holding a room that hibernated with sockets open here), `lease_lapse` (this node's lease ran out), `drain` (a draining node closing the sockets of hibernated rooms) and `move` (a room parked here being moved). Clients reconnect. A room that hibernates with sockets open keeps its record and wakes here ([ADR 0024](adr/0024-socket-home.md)), so `event` and `sweep` stay near zero; a steady rate means rooms are woken on another node than the one holding their sockets (a record changed behind this node's back). |
| `wasmkeep_websocket_sweep_reads_total` | counter | Ownership records the owner sweep read: once a minute, one per room with WebSockets open here that this node neither holds nor keeps parked, 5,000 a pass at most (the next pass goes on with the rest), and on one pass in ten one per parked record too (a safeguard). A pass stops at its first read the bucket does not answer. Each read is a bucket GET. |
| `wasmkeep_websocket_sweep_unreadable_total{read}` | counter | Ownership records the owner sweep could not decode, by `read`: `owner` (a room with WebSockets here that this node neither holds nor keeps parked) and `parked` (the safeguard re-read of a parked record, which is kept). Each is logged once per room and passed over, so the pass goes on with the rooms after it; it is read again on later passes. Should stay at 0: a nonzero value means a record was written by something other than WasmKeep, or damaged in the bucket. |
| `wasmkeep_parked_records` | gauge | Ownership records this node keeps for rooms that hibernated with WebSockets open here ([ADR 0024](adr/0024-socket-home.md)): each such room wakes here, wherever its next event lands. Bounded by the sockets a node accepts (50,000). They cost no request while they last; a node dying with many of them makes those rooms wait for [failover](failover-and-scaling.md#a-node-that-dies) (typically 15 to about 16 s after the last heartbeat, then a restore), as resident actors do. |
| `wasmkeep_actor_deletes_total{how}` | counter | Actor deletes this node recorded ([ADR 0028](adr/0028-actors-that-end.md)), by `how`: `self` (`delete-self`, at the end of its event), `self_durable` (`delete-self-durable`, in the call), `operator` (`wasmkeep actor delete`) and `expired` ([idle expiry](cluster-operations.md#idle-expiry)). On one node, recorded means the files removed. |
| `wasmkeep_blob_sweeps_total{tenant,app,outcome}` | counter | Sweep records of deleted actors' files this node acted on ([ADR 0030](adr/0030-files-and-static-assets.md)): `swept` (a namespace removed after a judgement), `not_deleted` (the actor is at the record's incarnation: the record dropped, no file touched), `final` (the record dropped after its last listing), `aged_out` (files are there and nobody could judge them for 25 hours: kept, and tried again every half hour), `failed` (a step failed; tried again within about half an hour) and `old_epoch` (an earlier life's files removed by the hourly pass). |
| `wasmkeep_blob_sealed_again_total{tenant,app,outcome}` | counter | Files in the clear that this node came to write back encrypted, once an app that was there already encrypts its files ([ADR 0063](adr/0063-files-encrypted-in-the-bucket.md#8-an-app-that-is-there-already)): `sealed`, `changed` (the app wrote or deleted it meanwhile, and that stays), `stuck` (it cannot be done here: the node's log says why) and `failed` (tried again later). Only `stuck` needs you |
| `wasmkeep_blob_ops_total{tenant,app,op,outcome}` | counter | File calls: `op` one of `head`, `get`, `put`, `read`, `write`, `delete`, `list`; `outcome` one of `ok`, `not_found`, `conflict`, `too_large`, `quota`, `not_allowed`, `unavailable`. |
| `wasmkeep_blob_unanswered_total{tenant,app,op}` | counter | Requests for a file that had an attempt without an answer, by `op`: `delete`, or `write` (the last request of a file over 16 MiB). Such an attempt may still take effect, after a later write of the file ([files](files.md#writing-over-a-file)). |
| `wasmkeep_blob_bytes_total{tenant,app,direction}` | counter | Bytes of files through the host, node links included: `in` (written), `out` (read; a stream counts its range when it opens). |
| `wasmkeep_blob_links_total{tenant,app,kind}` | counter | Links made: `download`, `upload`. |
| `wasmkeep_blob_links_mode` | gauge | 1 when this process presigns downloads (its start proof passed), 0 for node links only. Uploads are always node links. No app label. |
| `wasmkeep_blob_downloads_open` | gauge | Downloads through node links open now on this process, all apps together: at `--max-open-downloads` (512 by default), the next is answered 503. No app label. |
| `wasmkeep_blob_node_link_requests_total{tenant,app,outcome}` | counter | Node-link requests: `ok`, `expired`, `bad_token`, `wrong_app`, `exists` (an upload to a key that has a file), `wrong_size` (a body of another size or type), `busy` (an upload link sent again while its first body is arriving), `slow` (a body that stopped or arrived too slowly), `full` (a download past `--max-open-downloads`, answered 503). |
| `wasmkeep_blob_stored_bytes{tenant,app}`, `wasmkeep_blob_stored_files{tenant,app}` | gauge | The app's files at the last hourly count of its current epoch; `--max-app-blob-bytes` refuses writes and upload links while the bytes are over it. |
| `wasmkeep_actor_delete_failures_total{how}` | counter | Actor deletes that failed to be recorded, by `how` as above: the actor was given up, and its data is still the bucket's (for `self`, the delete is lost; `self_durable` returned an error; `operator` is tried again on the next pass). Steadily rising: the bucket refuses uploads. |
| `wasmkeep_expiry_passes_total` | counter | Idle-expiry passes this node ran as the collecting node (the lowest live id of the app, every 10 minutes, only while some class has a limit). Rising on one node of the app only. |
| `wasmkeep_expiry_candidates_total` | counter | Actors those passes found idle past their class's limit and acted on (1,000 a pass at most, plus up to 1,000 visits that find an actor already deleted and 1,000 that find an alarm in its database): each one costs an acquire and a restore. |
| `wasmkeep_expiry_due` | gauge | The backlog in view: ownership records past their class's limit, with no alarm entry in the part of the alarm index the pass read (at most ten pages) and no alarm armed on this node, in the windows the last pass of this node listed (at most ten pages of 1,000 records per class, each pass going on from where the one before stopped), less those it already knew to be deleted or in use. 0 while the node does not collect. A value that stays above 1,000 means the expiries do not keep up. Classes a pass did not reach, its budget spent first, are not counted. |
| `wasmkeep_expiry_kept_total{reason}` | counter | Candidates not deleted, by `reason`: `changed` (the record changed since the listing: woken meanwhile, or held, as a long-resident actor is), `alarm` (its database holds a pending alarm), `sharded_map` (a shard or the keeper of a sharded map), `aggregation_tree` (a node of one), `large_room` (an edge or the pusher of one), `directory` (one that has a map): the limit does not apply to these, `socket` (a WebSocket is open), `active` (resident or parked here, or a name that cannot be told back), `limit` (a deploy changed the limit during the pass, and the actor is not due by the new one), `deleted` (already deleted, nothing written since: the record is skipped while unchanged) and `failed` (the bucket or the restore; tried again on a later pass). A record found changed or held is not tried again until it is written again. |
| `wasmkeep_records_removed_total{by}` | counter | Ownership records of ended actors removed with their last history ([ADR 0054](adr/0054-ownership-records-that-are-removed.md)), by who removed them: the removal `pass` of the collecting node, idle `expiry` when it visits a deleted actor, or a `finisher` of a removal another node left (its mark found stale). Rises by the actors that ended a day (`--ended-record-age-secs`) before. `wasmkeep cluster verify` notes a mark older than a removal takes. |
| `wasmkeep_local_reclaimed_total{reason}`, `wasmkeep_local_reclaimed_bytes_total{reason}` | counters | Databases of actors that this node removed from its own disk, and the bytes they held. `removed`: the actor's record and history are gone from the bucket ([ADR 0054](adr/0054-ownership-records-that-are-removed.md), amendment 25); it rises on the nodes that held actors before another node removed them, a day or so after they ended. `unused`: the actor exists, nobody used the copy for the time set, and the bucket holds the same data ([unused local copies](cluster.md#unused-local-copies), with what is kept and why). |
| `wasmkeep_local_copies{tenant,app}`, `wasmkeep_local_copies_bytes{tenant,app}` | gauge | Older databases that restores set aside on this node's disk, and the bytes they take, counted at the start and every hour. No node reads them again, and none goes by itself before its actor is deleted: [which may be removed](cluster.md#copies-a-restore-set-aside). Rising steadily: actors come back to this node long after they left it. |
| `wasmkeep_local_copies_not_in_use{tenant,app}`, `wasmkeep_local_copies_not_in_use_bytes{tenant,app}` | gauges | [Local copies not in use](#local-copies-not-in-use) on this node at the last complete walk, and their bytes. |
| `wasmkeep_local_copies_not_in_use_oldest_seconds{tenant,app}` | gauge | Seconds since the oldest database in that count was last modified, measured when the walk ended. Zero if there were none. |
| `wasmkeep_local_copy_scan_timestamp_seconds{tenant,app}` | gauge | Unix time when the last complete walk ended. |
| `wasmkeep_local_copy_scan_entries_total{tenant,app}`, `wasmkeep_local_copy_scan_stats_total{tenant,app}` | counters | Directory entries visited, including repeat visits, and file metadata lookups, including checks for absent files. Both include work on unfinished walks. |
| `wasmkeep_local_copy_scan_errors_total{tenant,app}` | counter | Walks abandoned because a directory or file metadata could not be read. The last complete result stays on the page. |
| `wasmkeep_https_connections_total{outcome}` | counter | Connections to the [HTTPS port](deploy/https.md), by how their handshake ended: `ok`, `failed`, `timed_out` (10 s), or `address_full`: closed before one, since the client's address holds as many as it may (`--max-connections-per-address`). |
| `wasmkeep_https_certificate_end_seconds{name}` | gauge | When a certificate of the [HTTPS port](deploy/https.md) ends, in seconds since 1970, by the first name it is for. Alert at 14 days. |
| `wasmkeep_https_certificate_refused{name}` | gauge | 1 while the certificate's files, or the bucket for one that the nodes order, hold another that the node does not take; the log says why, and the one before is served. |
| `wasmkeep_certificate_orders_total{name,outcome}` | counter | Certificates that this node [ordered](deploy/https.md#automatic-certificates) (`ordered`) for a hostname, and attempts that failed (`failed`). One node does it for all. |
| `wasmkeep_certificate_order_failures{name}` | gauge | Attempts to order the hostname's certificate that failed in a row, on whatever node; at least 1 while none can be made. Every node that orders certificates shows it. `wasmkeep cluster status` says why. |
| `wasmkeep_write_idle_cuts_total` | counter | Connections this process closed because the client took nothing of a waiting answer for the [write-idle limit](security.md) (60 s; 10 s on the metrics listener), on any of its ports. Clients that go away in the middle of a large answer count too. |
| `wasmkeep_slow_routes_cut_total` | counter | Requests, calls, sockets and alarms that stopped waiting after 250 ms for the read that says which node holds their actor, because 512 on this node, or 64 for the same actor, already waited longer. Each then tries to take the actor here, which reads the record again: right, but slower, and never placed on a lighter node. Rising means a bucket that takes more than 250 ms to answer, under load. The 512 are for all the apps of the process, first come, first served. |
| `wasmkeep_parked_wakes_total` | counter | Wakes of a parked room on this node, each an acquisition at a new generation (the record's read and write). |
| `wasmkeep_parked_releases_total{reason}` | counter | Parked records given up, counted when the release is sent (one that does not land waits in the pending releases, retried), by `reason`: `last_socket` (the room's last socket here went), `drain`, `move`, `lapse` (this node's lease ran out: the release is pending, retried) and `stop` (a clean stop). |
| `wasmkeep_plain_events_dropped_total{reason}` | counter | Events whose writes were committed but not acknowledged when a hold ended without a flush ([ADR 0034](adr/0034-batched-plain-writes.md), sections 6 and 10), by `reason`: `stop` (a clean stop's deadline passed), `failure` (an upload, a capture or the database worker failed), `lapse` (the hold lapsed, as when the node lease ran out), `lost_lease` (another writer replaced the node lease: a fence, a twin or a deletion; the stop that follows counts here too, and a drop at the very moment of the loss may still count `lapse`), `panic` (an event panicked), `app_deleted` and `unbarriered` (a hold dropped without a barrier: a bug). It counts batched holds only: a strict class uploads each event's writes before the next starts, so it never counts here (a failed upload is reported where it fails). |
| `wasmkeep_unsent_age_seconds` | histogram | For batched classes: the oldest uncaptured commit's age at each capture, what `--max-unsent-age` bounds ([ADR 0034](adr/0034-batched-plain-writes.md), section 3). |
| `wasmkeep_segment_events` | histogram | Events per batched segment (buckets 1 to 1,000). |
| `wasmkeep_segment_bytes` | histogram | Encoded bytes per batched segment (buckets 4 KiB to 256 MiB). |
| `wasmkeep_segment_upload_seconds` | histogram | One segment's upload, from its first PUT to the bucket's acknowledgement, resends included (batched and strict classes). Only acknowledged uploads are observed. Compare with `wasmkeep_event_start_rule_wait_seconds` and `wasmkeep_batched_waits_total{reason="age"}`: holds with slow uploads point at the bucket; holds with fast uploads point at the node (capture, budget, CPU). |
| `wasmkeep_segment_upload_retries_total` | counter | PUTs of a segment sent again after an error, a stall or a race with an earlier attempt. Rising with a healthy node: the bucket or the link is flaky. |
| `wasmkeep_segment_upload_failures_total` | counter | Segment uploads given up without an acknowledgement (the actor's replication fails or the event errs, as for any failed upload). |
| `wasmkeep_bucket_request_seconds{operation,status}` | histogram | How long each bucket request took, with the labels of `wasmkeep_bucket_requests_total` but `family`; series appear at their first request. A listing counts to its last item or its drop, and a streamed delete's items from the one before. Slow `put` and `get` here with slow lease writes and heartbeat reads is the bucket; compare with `wasmkeep_segment_upload_seconds`, which is one segment from its first PUT to its acknowledgement, resends included. |
| `wasmkeep_runtime_schedule_lag_seconds` | histogram | A task sleeps 100 ms in a loop and records how much later than that it woke: the delay before the node's async runtime ran a ready task. Near zero on a healthy node. See [reading scheduling lag](#reading-scheduling-lag). |
| `wasmkeep_batched_waits_total{reason}` | counter | Times a batched actor's next event waited at the end of the one before (the event-start rule), by `reason`: `age` (a commit waited unsent past `--max-unsent-age`), `bytes` (the next segment was full, an event was over the cap, or the WAL asked for a checkpoint) and `budget` (the node's budget of segments in flight was full). |
| `wasmkeep_flush_seconds` | histogram | How long a batched `storage.flush` (or `exec-durable`'s flush) took, answered `ok` or not. |
| `wasmkeep_gated_answers` | gauge | Answers of [gated](what-saved-means.md#opt-in-to-gated-writes) actors that this node holds now, until the bucket has the writes they can speak of. It follows the load; a value that only grows means the bucket is slower than the callers. |
| `wasmkeep_gated_answer_bytes` | gauge | Bytes of those answers: heads, and the parts of bodies read so far. The bounds are 64 MiB for the node, and 4 MiB and 1,024 answers for one actor. They are looked at when an event ends: past one, the actor's next event waits. What is under way can pass them. |
| `wasmkeep_gated_answer_wait_seconds` | histogram | How long an answer of a gated actor waited for the bucket before it was told: about one upload, two when it just missed one. Answers that became "unknown" and callers that left are not observed. |
| `wasmkeep_gated_answers_unknown_total{reason}` | counter | Answers of gated actors told "unknown" (`503` with `x-wasmkeep-outcome: unknown`) in place of what the guest answered, and bodies that broke off, by `reason`: `hold_ended` (the node let the actor go before the bucket confirmed: a stop that ran out of time, a failed flush before a move, a delete), `upload_failed` (an upload was given up), `lease_lost` (the node lost the actor's lease), `capture_restarted` (the capture began again before the write was acknowledged). The write may or may not be kept; the caller decides whether to send it again. |
| `wasmkeep_witness_bytes` | gauge | Bytes held for other nodes on this process's witness disks, including orphaned apps, for classes with `writes = "peer-held"` (ADR 0046). A node announces `witness`, and holds bytes, only with a cluster listener and without `--no-witness`. |
| `wasmkeep_witness_orphan_bytes` | gauge | Held bytes for apps no longer served here. They stay charged to the disk budget; no sweep removes them (the sweep runs for each app this node serves). |
| `wasmkeep_witness_no_room_total` | counter | Appends refused because the node or app share has no room, the tenure holds what one may (8 MiB or 8192 segments), the replay record is full, or the process is stopping. A node asked to drain refuses the append instead (`wasmkeep_witness_calls_total{call="append",answer="refused"}`), which ends the level for that tenure. |
| `wasmkeep_witness_errors_total` | counter | Failed witness store operations, including a sealed generation, a tenure that is over (a later tenure of its actor is on the store), a wrong store id or a poisoned disk. An append refused by a draining node is not counted here. |
| `wasmkeep_witness_backlog_bytes` | gauge | The largest backlog of one actor held by this node: writes a witness acknowledged that the bucket does not hold yet (ADR 0046). At most 4 MiB per actor; a write past it waits for the bucket. |
| `wasmkeep_witness_backlog_age_seconds` | gauge | The age of the oldest segment among this node's actors' backlogs. At most 2 s; a write past it waits for the bucket. Rising with the bytes gauge is a slow bucket. |
| `wasmkeep_witness_backlog_waits_total` | counter | Writes the witness held that waited for the bucket because the backlog was at its bounds. Often is a hot actor or a slow bucket. |
| `wasmkeep_witness_rewrites_total{why,to,outcome}` | counter | Times a holder wrote its own ownership record a second time, at the same generation, to get the level back without a release: `why` is `tail` (it took the actor over, resolved the tail and drops it), `unnamed` (its record names no witness and one can be chosen now: once per tenure, right after its restore, since a `peer-held` acquisition names none), `gone` (its witness's node answers as another store), `leaving` (its witness's node drains, withholds `witness` or left) or `silent` (its witness did not answer for two minutes and another node can be chosen); `to` is what the record then names (`witness` or `none`); `outcome` is `written`, `conflict` (the record was another holder's: the hold is over) or `unresolved` (no answer: the same write is sent again, and the tenure's writes wait for the bucket until it is known). |
| `wasmkeep_witness_resumes_total` | counter | Times a tenure whose witness stopped answering got the level back on that same witness once it answered again, with nothing written to its ownership record. After a rolling restart this rises by about one for each tenure whose witness restarted. |
| `wasmkeep_witness_acquired_not_set_below_total` | counter | Acquisitions whose ownership record carried a recorded head not set below its generation. None should: an acquisition writes the `set-at` it inherited, or 0, and the app's follow gate keeps a node that follows its app from acquiring with evidence of an app deleted or created again since it prepared its files, so this stays at 0, and each one logs a `WARN` line with the record's key. A tenure acquired so counts that record as its "no witness": after naming a store, it cannot write "no witness" when that store leaves, and keeps naming it (`reason="spent"`) until its next tenure ([ADR 0046](adr/0046-a-write-acknowledged-once-another-node-holds-it.md), amendment of 2026-12-18). Report it as a bug. |
| `wasmkeep_witness_takeover_waits_total{reason}` | counter | Takeovers that did not restore because the record's tail could not be resolved, by `reason`: `no_answer` (the witness's node is down or unreachable), `other_store` (its node came back with another disk), `refused` (its store refused the seal), `bucket` (a listing or an upload failed), `not_a_chain`. The actor answers 503 until the store answers or an operator runs `wasmkeep actor accept-loss`. See [cluster operations](cluster-operations.md#an-actor-that-waits-for-its-witness). |
| `wasmkeep_witness_tails_total{outcome}` | counter | Tails resolved before a restore: `uploaded` (the store sealed and what it held was uploaded) or `covered` (a later generation in the bucket proved it, the store not asked), or `kept` (the store did not answer, or not with an answer that counts, and this node had owned the actor and kept the writes itself). |
| `wasmkeep_witness_tail_segments_total` | counter | Segments a takeover uploaded from a witness's store, or from what this node had kept. |
| `wasmkeep_owner_tails_total{outcome}`, `wasmkeep_owner_tails_bytes` | counter, gauge | Copies in memory of acknowledged writes that only the witness was known to have, of actors that this node gave up ([why](protocols/witnesses.md#when-the-owner-lives-and-the-witness-does-not)): `kept`; `no_room` (over 64 MiB in the process, so that actor waits for its witness if it is dead); `expired` (after an hour). `kept` that goes up means that uploads to the bucket fail: look there. |
| `wasmkeep_witness_sweeps_total{outcome}` | counter | Tenures of an app served here that this node's witness store held bytes of, with no call about them for an hour (counted from this process's start for one not called about since), that the store's sweep judged ([ADR 0046](adr/0046-a-write-acknowledged-once-another-node-holds-it.md), amendments of 2026-12-12, 2026-12-15 and 2026-12-23): `over` (the actor's ownership record shows that no takeover can ask for the tenure any more: dropped), `loss_accepted` (as `over`, after `wasmkeep actor accept-loss`: the bucket may never have held those bytes; in an app that does not [go by its ownership records](protocols/hand-over.md#which-history-is-the-actors), counted as `over` once a later hold of the actor was released), `removed` (as `over`, the actor and its record were removed), `dropped` (the bucket shows every segment the tenure held: the last one returned with the same bytes, each earlier one listed; what it held up to there was dropped, as the landing its owner never told would have dropped it; a tenure dropped in steps is counted once a pass, and one a call stopped part way is counted again when a later pass drops the rest), `not_in_bucket` (neither shows it: kept; the tenure is still held, or its owner was cut off before they landed), `unnamed` (an actor whose name the witness holds as a digest, that a listing of its class's ownership records did not show: kept, looked for again a day later, and taken as removed if that one does not show it either) and `failed` (the bucket did not answer, or the store's disk failed: kept). Each kept tenure is judged again an hour later. Steady `not_in_bucket` on a node whose `wasmkeep_witness_bytes` does not fall means bytes that may be the only copy of acknowledged writes: a takeover of their actor seals them, or `wasmkeep actor accept-loss` gives them up. |
| `wasmkeep_witness_owed_total{outcome}` | counter | Tries of this node to bring writes into the bucket that only its witness store held, their owner gone and nobody calling the actor ([ADR 0046](adr/0046-a-write-acknowledged-once-another-node-holds-it.md), amendment of 2026-12-25): `home` (the actor was taken over, so the bucket has them) or `failed` (not this time: tried again after 15 s, then ever later, up to 5 minutes), each with a log line. Some `failed` before a `home` are normal while the owner's lease runs out. |
| `wasmkeep_witness_owed_oldest_seconds` | gauge | How long the oldest of those writes are owed since a first try failed; 0 without any. Above 600 seconds, acknowledged writes are on this node's disk alone and do not reach the bucket. Keep its data directory, and read why in its log. |
| `wasmkeep_witness_reserve_missing` | gauge | Witness stores without the 4 MiB that each keeps to land and to seal on a full disk ([how](protocols/witnesses.md#a-full-disk)). While it is 1, the store holds no new writes, and owners wait for the bucket. Look at it when it is 1 for an hour (`min_over_time(wasmkeep_witness_reserve_missing[1h]) > 0`): make room on the volume of `--data-dir`, and delete no actor or witness files. It goes back to 0 at the next write for another node once the disk is not almost full, or at the next start. |
| `wasmkeep_witness_older_stores` | gauge | Witness stores set aside because the node was started from an older copy of its disk; 0 without any. It stays until the folder is removed. Alert above 0: actors may wait for the right disk ([what to do](cluster-operations.md#a-witness-with-an-older-disk)). |
| `wasmkeep_witness_swept_bytes_total` | counter | Bytes the sweep dropped. |
| `wasmkeep_witness_name_list_pages_total` | counter | List requests (1,000 keys each) of ownership records by that sweep, for the actors it holds by a digest of their name; also counted in `wasmkeep_bucket_requests_total{operation="list",family="owners"}`. Still at rest: it asks only while such a tenure is due. |
| `wasmkeep_witness_tails_started_total` | counter | Takeovers that sealed a tail's store and start uploading what it returned, counted once each, before the first upload, with an `INFO` line naming the actor, the tail's generation, its store's node (`witness`) and id (`store`), the head sealed at and the segments returned. A takeover cut between its seal and its uploads shows as a start with no `tails_total{outcome="uploaded"}` after it, and the next taker logs a start of its own. Tails covered by a later generation, and stores that do not answer, never start. |
| `wasmkeep_witness_tenures{tenant,app,class,level,reason}` | gauge | Resident tenures of `peer-held` classes held by this node: `level="peer"` acknowledges on a witness; `level="strict"` acknowledges at the bucket, with `reason` `unnamed` (its record names no witness: the gate of the version 3 ownership record is closed, no peer could be the witness, this node withholds `witness`, or, for a second or so after its restore, it has not named its witness yet), `tail` (it carried a tail, so it names none), `refused` (its record names a witness the level did not start on), `ended` (the witness failed or did not answer within a second, or an upload failed, during the tenure) or `spent` (the level is off and the tenure has named every store it may, and "no witness", in its record: it stays as it is until the actor's next tenure). A strict tenure does not stay so for its whole life: one whose witness answers again gets the level back on it (`wasmkeep_witness_resumes_total`), and one that is `unnamed`, carried a `tail` it has resolved, or lost its witness writes its record again (`wasmkeep_witness_rewrites_total`). Strict classes are not counted. A tenure counts as `peer` until a write finds its witness gone, so an idle actor whose witness has stopped still reads `peer`. A class's series appear at its first tenure and stay, at 0 once it has none. `sum(wasmkeep_witness_tenures{level="strict"}) / sum(wasmkeep_witness_tenures)` is the share of live tenures that are strict: some minutes after a rolling restart, it should be back near 0. A deploy that makes a class `peer-held` counts its live holds as strict (`unnamed`) until their next tenure. |
| `wasmkeep_witness_calls_total{call,answer}` | counter | Witness calls this node's store answered, by `call` (`append`, `landed`, `seal`) and `answer`: `held` (an append held, fsynced), `ok` (a landing taken, or a seal's tail returned), `no_room`, `behind` (an append that does not follow the tenure's head, or a seal at a head behind what the store knows landed: the taker lists again), `failed` (the disk failed or is poisoned) or `refused` (another store's id, a sealed generation, a tenure that is over, an append to a draining node, an invalid or conflicting call, or a replayed signature). A call whose signature or body does not check is turned away before it is read and is not counted. Every series is on the page from the first scrape. |
| `wasmkeep_witness_call_seconds{call}` | histogram | The round trip of each witness call this node made, from the request to its answer, by `call`; a call with no answer (a silent witness, a node unreachable) is not observed. Buckets step finely from 0.5 ms to 100 ms (8, 12, 16, 24, 32, 40, 48, 64 ms) so that the append's round trip reads against the level's estimate of about 32 ms. |
| `wasmkeep_witness_fsync_seconds` | histogram | The time this node's witness store spent in fsyncs for one call that wrote anything (the file, then the directory it changed, and the parent of each directory it created), on the same buckets. Its share of `wasmkeep_witness_call_seconds{call="append"}` on the owner is the disk's part of the round trip. |
| `wasmkeep_upload_budget_bytes_in_use` | gauge | Bytes of the node's 256 MiB budget of batched segments in flight in use now. |
| `wasmkeep_budget_share_part` | gauge | Each app's equal part of a budget the process shares between its apps (`budget`: `uploads` and `witness` in bytes, `restore_reads`, `restore_megabytes`), by tenant and app; half of it is a floor never lent to another app. |
| `wasmkeep_budget_share_in_use` | gauge | What each app holds now of a shared budget, by budget, tenant and app. |

Not there yet: traps by reason
(`wasmkeep_events_total{outcome="failed"}` and
`wasmkeep_cpu_budget_exceeded_total` cover them for now).

### Local copies not in use

A replicated app can leave a database on disk after an actor moves or
hibernates. The node counts databases it can match to actor names, excluding
actors resident, held, parked, waking, moving or restoring here. It skips
open databases, actors with sockets, a WAL with data, temporary restore or
sidecar files, and actors with files set aside by a restore. Bytes are file
lengths for the database, sidecar and shared memory file where present.
A missing sidecar does not rule out a database.

The four gauges first appear after a whole walk. They describe observations
made over time. A file or actor that changes during the walk may only be
reflected in the next one. Age measures database modification time, not
time since a move. The node reads no file contents and makes no bucket
requests for this report. It cannot tell who owns the actor now or whether
the bucket has the same data. **Do not use these numbers to decide which
files to remove.**

The node [removes unused copies](cluster.md#unused-local-copies) by itself
where it can prove that the bucket holds the same data. The others stay,
mostly those of actors written on another node since. So these gauges can
stay well above zero. `wasmkeep_local_reclaimed_bytes_total{reason="unused"}`
says what was freed.

In an app that goes by its ownership records, the node that settles
[sleeping actors](#metrics) (`wasmkeep_unproven_actors`) keeps a copy of each that it took. After
[a switch](cluster-upgrades.md#the-recorded-head-ownership-format) that can be most actors of the app. It stops while
the disk is short.

The process gives apps turns six seconds apart, each for up to 1,000 directory
entries: about an hour for a walk over 100,000 actors. Each class is read once for set-aside names and again for databases.
Above 1,024 distinct names with files set aside, the node repeats those
passes for the remaining names. Each database checked costs at most six
file metadata lookups. After a walk the app waits a minute before joining
the queue again. A restart starts the walk over.

### App limits

Check each node separately. A node with a full bucket cannot help one
that has run out. See [the node file](reference/node-file.md#request-and-actor-limits).

| Metric | Type | What it tells you |
|---|---|---|
| `wasmkeep_app_requests_per_second{tenant,app}` | gauge | Tokens earned per second on this node. |
| `wasmkeep_app_request_burst{tenant,app}` | gauge | Maximum tokens, also the starting balance. |
| `wasmkeep_app_actor_cpu_budget_seconds{tenant,app}` | gauge | Effective guest CPU budget per actor event, including the node default. |
| `wasmkeep_app_sql_cpu_budget_seconds{tenant,app}` | gauge | Effective CPU budget for SQLite per actor event. |
| `wasmkeep_app_sql_slots{tenant,app}` | gauge | Maximum guest SQLite calls at once. |
| `wasmkeep_app_sql_slots_in_use{tenant,app}` | gauge | Slots held now, including work waiting for a worker or the replica lock. |
| `wasmkeep_app_sql_waits_total{tenant,app}` | counter | Calls that had to wait for a slot. |
| `wasmkeep_app_sql_wait_seconds_total{tenant,app}` | counter | Time in the queue, counted when each wait ends, even on cancellation. |
| `wasmkeep_app_sql_wait_timeouts_total{tenant,app}` | counter | Waits that reached the event deadline. |
| `wasmkeep_app_limit_refusals_total{tenant,app,reason}` | counter | An empty app bucket (`reason="request_rate"`) refused an HTTP request, an upgrade or a subscription. |

Slots and waits appear for apps with `max-sql-in-flight`. Compare
waits with `wasmkeep_app_sql_seconds_total` and
`wasmkeep_runtime_schedule_lag_seconds`. A slot timeout cuts the event.
A SQL CPU refusal alone does not count as a timeout.

The rate, burst and refusal series appear for apps with a rate limit.
CPU traps still count in `wasmkeep_cpu_budget_exceeded_total`. The
[client rules](project-file.md) have their own counters.

### Live app usage

Each configured app has these counters from the first scrape. They start again
when the process restarts. Sum the rates across nodes. For example, this gives
the average number of resident actors over five minutes for each app.

```promql
sum by (tenant, app) (rate(wasmkeep_app_resident_actor_seconds_total[5m]))
```

| Metric | Type | What it tells you |
|---|---|---|
| `wasmkeep_app_requests_total{tenant,app}` | counter | Outside requests, including upgrade attempts, static assets and file links served by a node. |
| `wasmkeep_app_guest_seconds_total{tenant,app,kind}` | counter | Time charged while guest code runs on its thread, for `actor` and `front`. |
| `wasmkeep_app_sql_seconds_total{tenant,app}` | counter | Time charged for guest SQLite statements on the worker thread. |
| `wasmkeep_app_resident_actor_seconds_total{tenant,app}` | counter | Time from mailbox registration to removal, summed over actors. Two actors resident for one second add two seconds. |
| `wasmkeep_app_bucket_requests_total{tenant,app,operation}` | counter | Store calls under the app's keys, with the same operations as [bucket requests](#bucket-requests). |
| `wasmkeep_app_bytes_total{tenant,app,peer,direction}` | counter | Bytes `sent` or `received` by the node, by peer. |

The node that takes the client request counts it once, even if another node
runs it. This includes refusals after routing to a running app. With an
app request limit, each channel subscription also counts once, even if
refused. Other frames add nothing. Health checks,
requests rejected before routing, calls between actors, front calls and alarms
add nothing. On a shared plaintext port a forward can be unsigned. A client
that supplies both the forward mark and the app header can look like a peer.
Use the separate cluster port and refuse plaintext hops to avoid this.

Guest work counts where it runs. The runtime adds each stretch of guest code
between Wasmtime hooks, including start functions. Host calls and time waiting
to resume are excluded. The meter starts with elapsed time capped at two epoch
ticks per stretch. It switches to the thread CPU clock after an epoch check
or a stretch longer than a quarter tick. Even then, stretches up to 50 µs
use elapsed time. Preemption can raise the estimate. SQLite uses its own
thread CPU clock and includes failed statements. Both meters fall back to
elapsed time outside Linux and macOS.

Each peer has its own counting point.

- `client` counts HTTP body data read or handed to HTTP at ingress. A WebSocket
  counts text and binary payloads at the actor, even through a relay. Local
  channels count at the handoff to the channel. Framing, control messages,
  HTTP headers and TLS are excluded.
- `service` counts HTTP body data as the node sends a guest request or reads
  its answer, including streams.
- `connector` counts reads and writes at the connector socket. This includes
  protocol and TLS bytes, also for an external S3 binding.
- `bucket` counts upload data submitted to the store, including parts, and
  download data read from it. A range counts only the bytes returned.
  Listings, metadata and copies within the bucket add no bytes.

For bucket calls and bytes, the node checks the configured prefix and the
app's exact `apps/`, `state/` and `formats/` roots. Other work, including
node leases, uses `tenant=""` and `app="unattributed"`. Listings use their
prefix. Copies and renames use the source. A delete counts per key.
A multipart upload counts once at its start. The node cannot see retries
inside the S3 library, extra listing pages or direct downloads by signed
link. A failed upload may have sent less than the store accepted. These
counts measure work at the node and cannot confirm delivery.

### Saved app usage

`serve` saves the [live app counters](#live-app-usage) every five minutes
and at a clean stop. Read them even after a restart or an app deletion.

```bash
wasmkeep app usage --app acme/shop --bucket s3://example/prod
wasmkeep app usage --all --month 2026-11 --bucket s3://example/prod --csv
wasmkeep app usage --all --day 2026-12-27 --data-dir .wasmkeep/data --json
```

Dates are UTC. Without a date the command reads this month. The table
shows requests, actor and front time together, SQLite time, actor-hours,
bucket calls and bytes sent to clients. JSON and CSV give every counter
in [the stored units](adr/0059-saved-app-usage.md#text-form). JSON has a
`warnings` array. CSV has a separate row for each warning. Read columns
by header name. Later versions may add columns. Shared bucket work,
including saving usage, stays on the live page as unattributed work.
There is no estimate of stored bytes or of the provider's bill.

If the command cannot read or decode one object, it skips that object.
All three formats name the key and say it was not counted. The exit
code stays 0. Check warnings before using the totals. A failed listing
still fails the command.

One process writes one total per app and day. A restart adds another
object. Only days with work have one. App background reads count as work.
Reusing an app name adds to the same report. With no bucket, read the
server's data directory. A bare component or `--actor` uses `default/default`.

A start without a final sample leaves the time after the last write
unconfirmed. While reading the current period, the latest run does not
warn until its last sample is more than twice its sampling interval old
(ten minutes with five-minute samples). A later run or a past reporting
period still exposes an unfinished record. When peers wrote, the
command warns about gaps longer than twice the larger sampling interval
at the two ends. That is ten minutes for two five-minute intervals.
The node may have been idle or absent. The command prints UTC intervals
and never fills them in. Membership today cannot prove who ran last month.
An entire process can be invisible if it died before its first write.
Samples fall on five-minute boundaries. Writes follow up to 60 seconds
later. A crash can lose five minutes plus that delay and the time to
write. A failed write can extend that window. A later successful write
recovers the running total. A clean stop skips the delay and waits up
to two seconds, including any write in progress.

If the node logs that it cannot save usage, check write access to
`usage/` or free space on the local disk. It continues counting, tries
again at the next turn and repeats the warning at most once an hour.
The daily collector keeps 13 months. After 1,000 deletions it continues
at the next sample. A [bucket lifecycle rule](deploy/buckets.md#rules-of-the-bucket)
can also handle expiry.

### Attributing a slow publish

Read the three timing histograms for the room's `tenant`, `app` and
`class`, then compare event duration by `kind`. They never label an actor
name. They use the existing seconds buckets (100 µs through 30 s, plus
`+Inf`); `_count` counts observations and `_sum` is their total seconds.

- High `wasmkeep_mailbox_wait_seconds` means events cannot get their
  mailbox turn. It covers accepted HTTP/call, alarm and WebSocket jobs,
  including jobs later abandoned or refused by ownership checks. It ends
  when the job takes the actor state, before ownership, restore and guest
  preparation; creating the mailbox's initial state is included. Admission
  retries before the successful enqueue are excluded, as are jobs that
  never start. Internal maintenance jobs do not create observations, but
  can delay queued events.
- High `wasmkeep_event_duration_seconds{kind="alarm"}` can explain
  publishes waiting behind a room's fan-out round. High `kind="fetch"`
  points to its HTTP/call handlers. This is wall time, including database,
  outbound calls and guest `flush` waits, not CPU time. `websocket` groups
  open, message and close callbacks; `other` covers initialization.
  `wasmkeep_events_total` has kind names of its own.
- High `wasmkeep_event_start_rule_wait_seconds` points to the batched
  boundary, including upload-budget pressure and waiting for an upload.
  [ADR 0034 section 3](adr/0034-batched-plain-writes.md#3-when-an-event-may-start-and-the-loss-bound)
  applies this rule **after the previous event's answer**, inside its
  mailbox job. The observation includes boundary/capture work even when
  no upload wait is needed, and the copy of a periodic snapshot started
  at that boundary (`work="snapshot_copy"`), never its upload. Strict holds
  do not create this timer or a series. Use `wasmkeep_batched_waits_total`
  for the reason (`age`, `bytes`, `budget`).

A mailbox can be busy even when guest events occupy little of its time.
`wasmkeep_mailbox_host_work_seconds` accounts for that time, including
maintenance jobs that never enter a guest. Its bounded `work` values are:

- `stale_alarm_hint`: clearing a nonempty stale alarm hint, including its
  barrier wait, fencing, bucket LIST and DELETEs. Compare its rate with
  `wasmkeep_alarm_stale_hints_total` to distinguish frequent stale deliveries
  from slow clears, and `wasmkeep_alarm_deliveries_total` for where the
  stale deliveries come from. A moved alarm can leave an old index hint to clear later.
- `complete_uploads`: the resident-only upload completion job's pump/capture.
- `snapshot_copy`: copying the database for a batched hold's periodic
  snapshot, at an idle uploader in a mailbox gap (the main file and the
  captured part of the WAL, page checksums checked). Its encoding and
  upload run off the mailbox and are not here. It grows with the
  database's size; a busy actor pays it about once per 64 segments, or
  64 MiB of them.
- `flush_to_barrier`: a barrier flush outside another named host operation.
- `hibernate`: the pre-drop step for idle, eviction and shutdown, including
  time spent in a step interrupted by a newly queued job.
- `restore`: mailbox state creation, cold ownership acquisition/bucket restore
  and cold instance preparation before the first event. Failed state creation
  and waiting for an old state's resources to close are included.
- `other`: each executed job's remaining wall time after subtracting recorded
  guest events and named host work. This includes admission/ownership probes,
  alarm indexing, strict replication, batched event-start boundary work,
  moves/drains, operator deletes/restores, idle expiry and blob-sweep judgments.

Nested operations belong to the outer named operation: a stale-hint clear's
flush is not also recorded as `flush_to_barrier`. Initialization guest events
are subtracted from `restore` and remain guest `kind="other"`. Completed jobs'
guest and host sums therefore partition their elapsed time; pre-drop steps
add mailbox occupancy separately. Queue/admission waits, idle time and
background uploads outside the mailbox are excluded. A host panic's unrecorded
event time falls into the enclosing host category, or `other` if there is none;
normal guest traps retain their event timing.
No actor names are labels, so these are app/class aggregates, not individual
actor utilization. Observations arrive when each operation finishes; a scrape
in the middle of a job can temporarily see only part of its attribution.

For the class's occupied mailbox seconds per second, compare:

```promql
sum by (tenant, app, class, work) (
  rate(wasmkeep_mailbox_host_work_seconds_sum[5m])
)
```

with `sum by (tenant, app, class, kind)
(rate(wasmkeep_event_duration_seconds_sum[5m]))`. These rates can exceed one
when several actors in a class run concurrently. Do not add the start-rule
histogram to them: it overlaps `other` (or a containing host operation).

These are attribution signals, not three additive parts of an individual
acknowledgement. A boundary hold overlaps the mailbox wait of every event
queued behind it, and can also run with no event queued. Do not subtract
histogram quantiles or add their sums to estimate request latency. An HTTP
or actor-call answer can arrive before its guest event finishes; ownership,
restore, networking and post-event strict replication are not guest event
time. A slow publish with high queue wait but short fetch duration is
waiting behind other work; the alarm and start-rule histograms distinguish
long handlers from batched replication backpressure. Class histograms
aggregate all rooms in that class.

For example, compare p99 event duration by kind over five minutes:

```promql
histogram_quantile(0.99,
  sum by (tenant, app, class, kind, le) (
    rate(wasmkeep_event_duration_seconds_bucket[5m])
  )
)
```

### Alarm deliveries

The node's timer hands each due alarm to the actor's mailbox as one
delivery, which reads the committed alarm and runs `on-alarm` if it is
still due. `wasmkeep_alarm_deliveries_total` counts how those deliveries
ended. In steady state each alarm round is one `ran` delivery; a `stale`
one is a delivery whose time no longer matched the committed alarm, and in
a cluster each one costs a stale-hint clear inside the mailbox (a flush, a
fence, a LIST of the index and DELETEs, the `stale_alarm_hint` work above).
Stale deliveries per round:

```promql
sum by (tenant, app, class) (rate(wasmkeep_alarm_deliveries_total{outcome="stale"}[5m]))
/
sum by (tenant, app, class) (rate(wasmkeep_alarm_deliveries_total{outcome="ran"}[5m]))
```

A ratio near zero is expected: stale deliveries come from index entries
left by an earlier owner or a failed DELETE, and from alarms moved or
cleared while their delivery was due. A ratio of one or more on a busy
actor means the same
round is being delivered several times. `duplicate` deliveries cost a
mailbox turn but no clear; `wasmkeep_alarm_dropped_deliveries_total`
counts deliveries redelivered after the mailbox dropped them.

### Bucket requests

Every bucket request a node makes is counted: leases, heartbeats, the alarm
index, replication, restores and following a deployed app. `operation` is
`get`, `head`, `put` (conditional writes included), `delete`, `list`,
`copy`, `rename` or `multipart`. `status` is:

| Status | Means |
| --- | --- |
| `ok` | The request succeeded. |
| `not_found` | The object did not exist. Routine: a lease or an app not created yet. |
| `precondition` | A conditional write or read lost its condition (the object exists, or changed since it was read). Routine for leases: another node won the race. |
| `error` | Anything else: unreachable bucket, refused credentials, throttling, a server error. |

`family` is what the key holds, read from where the bucket's layout puts
it (the same set as the `family` attribute of the `bucket` trace span):
`nodes` (node leases and heartbeats), `control` (drain intents and their change marker), `formats`, `usage` (saved app counters), `apps` (deploy pointers, manifests, components, secrets), `assets`, `wal`, `snapshot`, `history` (the rest of an actor's history), `owners`, `leases`, `alarms`, `moves`, `deletes`, `restores`, `ended`, `blobs` (files, their usage and sweeps), `other`. A listing takes the family of its prefix, a copy or a
rename that of its source; a listing of a whole root or of no prefix, and
a delete that failed before naming its key, are `other`. The set is fixed,
so the series are bounded. `sum by (family)` of a `rate()` is what each
part of the cluster costs in requests:
[Bucket requests at rest](benchmarks.md#bucket-requests-at-rest) reads it
that way.

Watch `status="error"`; the other two are part of normal operation. A
listing counts once per call, however many pages it took: S3 and R2 return
1,000 keys a page, so a cleanup pass over an actor with 10,000 objects in
the bucket counts 1 `list` request here but bills about 10. A restore of
that actor, with a bucket that takes 100 ms or more for a page, lists it in
parts of a page each, side by side, and counts each of them: 11, and bills 11.

`wasmkeep_bucket_request_seconds` times the same calls. Read it by
operation: slow `put` (the node's lease and segment writes) and slow `get`
(heartbeat reads) together, with `wasmkeep_segment_upload_seconds` rising,
is a slow bucket or link.

Compare that with `wasmkeep_bucket_first_byte_seconds`. Each HTTP attempt
that gets headers contributes once. This includes connection setup and
the upload on both lanes and overflow. It excludes reading the response
body. A retry with an answer adds another sample.

`wasmkeep_bucket_connections` adds the [lanes and overflow](deploy/buckets.md#connection-choice)
seen answering on this node. It can exceed 32. A new socket first
counts when its response headers arrive. A silent close can count
until idle expiry. The gauge is zero when the node uses only the
plain client, including when the preference is off or HTTP/2 is enabled.
`wasmkeep_bucket_slow_connections_closed_total` counts only connections
the client retired for speed. Neither metric names a connection.

These four histograms (`wasmkeep_bucket_first_byte_seconds`, `wasmkeep_segment_upload_seconds`,
`wasmkeep_bucket_request_seconds`, `wasmkeep_runtime_schedule_lag_seconds`)
have the bounds 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 500 ms
and 1, 2, 2.5, 5 and 30 s (the other duration histograms stop at 0.25, 1,
5 and 30 s above 100 ms), so a p99 between 0.25 s and 30 s, or a shift
across 1 s or 2 s, reads from a bound and not from an interpolation.

### Reading scheduling lag

`wasmkeep_runtime_schedule_lag_seconds` is how much later than 100 ms a
sleeping task woke. It measures the node, not the bucket: a runtime with
every worker busy (CPU-bound guest work, blocking calls, a starved host)
runs ready tasks late, and this histogram shows it. Read it next to
`wasmkeep_node_lease_write_milliseconds` and
`wasmkeep_bucket_request_seconds{operation="put"}`:

- Lease writes slow and scheduling lag high: the node is slow; the bucket
  may be fine. Look at CPU, steal and the events running.
- Lease writes slow and scheduling lag near zero: the bucket or the link is
  slow.
- Scheduling lag high alone: the node is overloaded, and the next lease
  write or heartbeat will be late with it.

The lag is a lower bound on what a request or write waits for the runtime.

### Placement at wake-up

A node about to wake an actor nobody holds sends that one wake-up to a
clearly lighter node of the app ([ADR 0041](adr/0041-placement-at-wake-up.md),
[how it scales](failover-and-scaling.md#placement-at-wake-up)). Read the
four `wasmkeep_placement*` series together:

- An idle cluster, or one an even hash keeps level, shows only `floor`
  and `band` in `wasmkeep_placement_kept_total`, and no placements.
- A node that joined shows `acquired` rising in
  `wasmkeep_placements_received_total` while its `wasmkeep_placement_fill`
  climbs, then quiet once it is within the band.
- `refused` or `fuller` in `wasmkeep_placements_received_total` beside
  `refused` in the senders' `wasmkeep_placements_total` is a number that
  was behind: each costs one hop, and the event ran where it woke.
  Steadily rising, the heartbeats are late (see `wasmkeep_listing_seconds`).
- `failed` in `wasmkeep_placements_total` counts client-visible 503s: a
  chosen node died or stopped answering between its heartbeat and the
  hop.
- `no_candidate` everywhere with fills apart: the other nodes do not
  announce `place` (an older version, or `--no-placement`), or their
  heartbeats are stale.

Every placed hop also counts in `wasmkeep_forwards_total`, and each
request for a placed actor costs a forward while it stays resident.

### Failovers

`wasmkeep_failovers_total` counts, on the node that took them, actors
taken from another node whose node lease was fenced (or released with the
actor still recorded as its own, ttl plus grace earlier): that node died,
was cut off from the bucket, or stopped without releasing the actor ([ADR
0020](adr/0020-one-lease-per-node.md)). An actor that moves because its
owner hibernated it, shut down, or gave it up is a hand-off (the owner
released it) and is not counted, nor is a node taking back its own actors
after a restart. Sum
it over nodes for the cluster; outside rolling restarts of crashed nodes it
should stay near zero.

A node whose lease writes fail while its other writes still land (a slow
or throttled bucket that times the lease write out, an error on that one
key) can also hand actors over without a fence: once its lease ran out, an
event that reaches one of its actors before its lease task sees the lapse
gives the hold up, and that release can land ([ADR
0020](adr/0020-one-lease-per-node.md), section 1). The node that takes the
actor then sees an ordinary released actor and counts no failover; the
node that released it counts it in `wasmkeep_releases_after_lapse_total`
(a lower bound: a release whose reply was lost is not counted) and logs
`released an actor after this node's lease ran out` for the first one,
then how many there were once its lease is valid again. With the
defaults it can happen from 8 s after the send of the node's last
acknowledged lease write: by then `wasmkeep_node_lease_failures_total`
has counted at least one failure, though the rule on it below may not
have fired yet. A node with WebSockets open hands over every actor that
has them at that moment: the lapse closes the sockets, and each close is
an event that gives the hold up.

### Grafana dashboard

[`deploy/grafana/wasmkeep.json`](../deploy/grafana/wasmkeep.json) shows
the metrics to look at first, 19 of those above, in the panels below. To
see it on a running cluster, the
[Compose example](../deploy/compose/README.md#with-prometheus-and-grafana)
starts three nodes with Prometheus and Grafana, the dashboard loaded.
Otherwise import it in Grafana (Dashboards, New, Import) and pick
your Prometheus data source; it needs Grafana 10 or later. It assumes
Prometheus adds an `instance` label to each node's series, as it does by
default, and filters by node and class.

| Row | Panels |
| --- | --- |
| Overview | Nodes ready and not ready (with the reason), resident actors, open WebSockets, failovers over the time range. |
| Events | Events per second by class and outcome, the failed share by class, duration p50 and p99, events stopped by the host (wall clock, lost lease, CPU budget). |
| Actors and placement | Wakes and hibernations, instantiation p50 and p99, forwards by kind, alarm admission retries. |
| Bucket and leases | Bucket requests by operation and by status (the `family` label is summed over), durable write p50 and p99, bucket errors and node lease failures per node, failovers per node. |
| Failover waits and refusals | Requests kept for a takeover, by how the wait ended; admissions refused, by reason. |

A test (`the_grafana_dashboard_uses_only_metrics_that_exist`) fails if the
dashboard queries a metric the page does not have.

### Alerts worth having

Load [the rules](../deploy/prometheus/alerts.yml) with `rule_files` in
`prometheus.yml`. The [Compose example](../deploy/compose/README.md#with-prometheus-and-grafana)
loads them. Use the job name `wasmkeep` and keep the `instance` label.
Keep stopped nodes in the scrape targets. A node that disappears from
the target list has no `up` sample.

#### Critical means wake someone

- `WasmKeepNodeDown` fires after a minute of failed scrapes.
- `WasmKeepDiskAlmostFull` fires after two minutes below the free space limit.
- `WasmKeepLeaseLost` fires after two minutes without a valid node lease.
- `WasmKeepAppRefused` fires after two minutes when a running app cannot
  use its deployed version, secrets or encrypted state.
- `WasmKeepNodeNotReady` fires after two minutes not ready, whatever the
  reason. The three above name theirs, so one cause can fire two alerts.
  Group them by `instance` in Alertmanager.
- `WasmKeepAppDown` means an app failed to run for two minutes on a process
  that can still serve other apps.
- `WasmKeepWitnessOwed` fires as soon as the oldest write still owed to
  the bucket is over ten minutes old. Preserve the witness disk.
- `WasmKeepWitnessDiskOlder` fires at once when a node was started from an
  older copy of its disk, and ends when the set aside folder is removed
  ([what to do](cluster-operations.md#a-witness-with-an-older-disk)).

#### Warning means look at it today

- `WasmKeepNodeLeaseWriteFailing` counts any failed lease write in five minutes.
- `WasmKeepNodeFenced` reports a fence in the last 15 minutes.
- `WasmKeepFailover` reports a takeover in the last 15 minutes.
- `WasmKeepFailoverWaitsFailed` reports a 503 during a takeover in the last
  15 minutes. Check whether the wait expired or the queue was full.
- `WasmKeepDurableWritesSlow` means the 99th percentile stayed above
  one second for five minutes.
- `WasmKeepEventsFailing` means over 1% of a class's events failed for five minutes.
- `WasmKeepBucketErrors` means bucket requests failed in every five-minute
  window for five minutes.
- `WasmKeepAdmissionRefused` uses the same windows for `capacity`,
  `overloaded` or `wrong_app` refusals.
- `WasmKeepAdmissionUnavailable` waits 15 minutes for repeated
  `unavailable` refusals. A few during a deploy are normal.
- `WasmKeepResealStuck` means actors stayed stuck for ten minutes.
  Waiting for the retention window is normal.
- `WasmKeepStateKeysDenied` reports three minutes of denied key reads.
  If encrypted state blocks service, the app refusal takes priority.
- `WasmKeepNodeAlone` means Prometheus saw only one distinct node id for
  an app for ten minutes, and more within the last day. Check the targets before assuming a peer failed.
  Give each cluster a distinct `cluster` target label if they share a job.
  A cluster that always had one node stays quiet, and so does a process
  with no node id.
- `WasmKeepCertificateEnding` means a certificate of the [HTTPS port](deploy/https.md)
  ends within 14 days and was not renewed.
- `WasmKeepCertificateRefused` means a node has not taken a new certificate from its
  files, or from the bucket, for an hour. The one before is served to its end.
- `WasmKeepCertificateNotOrdered` means every try to order a hostname's certificate
  failed for a day. `wasmkeep cluster status` says why, and
  [the guide](deploy/https.md#when-it-does-not-work) what to do.
- `WasmKeepClockOff` means a node's clock was more than 1.5 s off from the other nodes'
  for five minutes. Have the machine's time service set it
  ([how far is safe](protocols/leases.md#a-clock-that-is-off)).
- `WasmKeepPoolFull` means all connections in a binding's confirmed share
  were busy for five minutes. This requires `pool-total` and a positive share.

A clean drain releases actors. Killing a node can cause a fence or a
takeover even during a planned upgrade. The [tests](../deploy/prometheus/alerts.test.yml)
check a clean rolling upgrade with 30 seconds per node, firing and recovery.
Run both checks from the repository root.

```sh
promtool check rules deploy/prometheus/alerts.yml
promtool test rules deploy/prometheus/alerts.test.yml
```

### Numbers to check during an incident

The [metrics list](#metrics) gives the names and labels for each of these
checks. Compare counters over the same time window on each node.

- **Slow writes or takeovers.** Compare the share of strict witness tenures
  with backlog waits, takeover waits and upload retries. Check failed uploads,
  dropped events, refused sealed writes and retained tails. If witness bytes
  keep growing, check how often sweeps report `not_in_bucket`.
- **Missing peers.** Compare heartbeat age with the lease horizon (10 seconds
  by default). Check listing time, early reads, failed reads, stale leases,
  lease conflicts and failed removals. Compare placement refusals with
  misplaced actors and moves that found no target.
- **Refused calls.** Break down unavailable requests by cause. Check signature
  refusals, dropped signatures and calls signed before start. A few after a
  restart are normal. A steady rise warrants checking the clocks.
- **Database waits.** Compare claimed connections with the total and each
  node's share with its confirmed claim. Check calls without a share, breaker
  trips, failovers, rollback times and abandoned transactions.
- **Old or missing data.** Check failed snapshots, restores, objects left out
  of restores, and failed deletes of actors or history. Compare overdue expiry
  work with skipped sweeps and dropped passes.
- **Slow requests or disconnects.** Check scheduling lag, slow routes, front
  calls and errors, asset digest mismatches, rate limits and alarm retries.
  Compare queued bytes with the cap and requested socket limits with effective
  limits. Check unreadable owners, owner closes, queue refusals, channel closes
  and failed handshakes. Check dropped logs, dropped spans and export failures
  if the records look incomplete.

### Backup age

`wasmkeep backup create` runs once and exits. Monitor the exit status of
the service the timer starts. Also check when it last succeeded so a
missed run is visible. The node has no backup age metric.

Run `wasmkeep backup list --from ARCHIVE` against the [backup archive](deploy/backup-and-restore.md).
Find the newest `complete` run with `0 failed`. Its id starts with the UTC
start time (`YYYYMMDDTHHMMSSZ`). Report a missing run or one older than
your backup interval plus the time you allow for a run to finish.

## The node's log

`wasmkeep serve` and `wasmkeep dev` queue up to 4 MiB for stderr. When a new
line does not fit, the node leaves it out and keeps serving. A warning in
its place says how many lines were left out together. A write error also
counts towards `wasmkeep_log_lines_dropped_total`. The node tries the next
line. On exit it waits up to one second for the log.

## What actors print

What an actor writes to stdout or stderr (Rust's `println!` and
`eprintln!`, `console.log` in TypeScript, `print` in Python, `printf` in C)
reaches the node's log, one entry per line, as target `wasmkeep::guest` with
the app (`app=tenant/app`), the actor as the app names it
(`actor=class/name`) and the stream; the front's (the stateless component)
says `actor=_front`. Every other log line about an actor names it the same
way:

```text
INFO wasmkeep::guest: guest output app=acme/shop actor=orders/42 stream="stdout" line="order 42 shipped"
```

- **Limits:** `--guest-log-rate` lines a second per actor instance (50 by
  default, with bursts of twice that), 1,000 a second for each app the
  process serves and 5,000 for the process. Past them, lines are dropped
  and counted
  (`wasmkeep_guest_log_dropped_total`), and the actor's next logged line is
  preceded by a warning saying how many were. `--guest-log-rate 0`
  discards everything.
- **Lines:** a line is logged when its newline arrives; one left without
  it is logged when the instance ends (hibernation, a trap). The text is
  the last field, quoted, with `"` and `\` escaped (`\"`), and so are
  controls, format characters such as bidi controls, and line separators
  (as logfmt and JSON write them: `\t`, `\n`, `\u001b`, `\u202e`); an
  actor name, or an error a guest caused, that needs it is
  escaped and quoted the same way. A line is cut at 4 KB once escaped. So
  a guest cannot forge entries or fields, reorder or colour a terminal. Writes never block or fail the guest.
- **Filtering:** the usual `RUST_LOG`, e.g. `RUST_LOG=info,wasmkeep::guest=warn`
  to keep only the drop warnings, or `wasmkeep::guest=off`.
- Actors log what they choose to: whatever they print (a secret included)
  lands in the node's log, and wherever that is shipped.

## Read one app's logs

Add `--log-format json` to each service's `wasmkeep serve` command.
Keep stderr in the system journal. Use a unit that runs only WasmKeep.
The reader trusts the unit's output. Keep the default journal line limit
or allow at least 32 KiB per entry. Text remains the default.

On the node, try this with an account that can read the system journal.

```sh
wasmkeep logs --local --app acme/shop --since 10m
```

This reads `wasmkeep.service`. Pass `--unit shop.service` for another unit.
The default window is ten minutes. Choose from one second to 31 days.
The journal may retain less.

For several nodes, save this as `ops.toml` on your machine.

```toml
[nodes.a]
host = "shop-a"
unit = "wasmkeep.service"

[nodes.b]
host = "shop-b"
unit = "shop.service"

[nodes.c]
host = "shop-c"
unit = "wasmkeep.service"
```

Each host is an alias in your SSH config. Set its `HostName`, `User` and
`IdentityFile`. Set `IdentitiesOnly yes`. Check each host key with the
operator and pin it in `known_hosts` first. WasmKeep runs your `ssh` in
batch mode with strict host key checks. It requests the fixed command
`wasmkeep logs --read-journal`. It stores no key or password.

On each node, use a dedicated account with read access to the system
journal. Install the reader and keep its executable and search path under
administrator control. Disable password login for this account. Give the
account no unrestricted keys. Put the following on one line in its
`authorized_keys`. Replace the path, unit and public key for that host.

```text
restrict,command="/usr/local/bin/wasmkeep logs --read-journal --app acme/shop --unit wasmkeep.service" ssh-ed25519 PUBLIC_KEY
```

The key runs only this reader. The forced command fixes the app and unit.
Filters arrive as JSON on stdin. A different app or unit fails before
the journal opens. Anyone with this key can read all retained events
for that app in the allowed window. Guests can print secrets. Actor names
and errors can also contain private data. The OS account itself can read
other units if you grant it journal group access. Protect it accordingly.

```sh
wasmkeep logs --app acme/shop --nodes ops.toml --since 10m --follow
wasmkeep logs --app acme/shop --nodes ops.toml --actor orders/42 --level warn --json
```

Example output for the first command follows.

```text
12:04:01 b orders/42 stderr info "timeout"
c unreachable, partial
```

Times are UTC. The name comes from the file. The reader merges by time
and then name. It keeps each journal's order and warns on backward time.
Live entries may arrive late. Use Ctrl-C to stop following.
`--level` sets a minimum. Guest stdout and stderr are both `info`.
Drop counts are warnings. `--json` prints one version 1 event per line.
It keeps guest text in `text`. Missing fields such as `trace_id` are null.
Only events with one exact app label pass. Shared and unlabelled events
stay on the node.

List up to 64 nodes. Each reader scans pages of at most 1 MiB.
It checks the boot ID and journal cursor before resuming. A lost cursor
reports a gap. A node with only text or no evidence of JSON reports
`unsupported`. Upgrade it and enable JSON. Check stderr for partial
results. Other nodes keep going. The command exits nonzero on a partial
read, including when you stop following. Start a new query after recovery.
Journal retention and rate limits can remove entries before a read begins.

## Ingress admission

| Metric | Type | Meaning |
| --- | --- | --- |
| `wasmkeep_rate_limit_requests_total{outcome}` | counter | Decisions for apps with configured limits: `admitted`, `quota` (429), `capacity` (429 without safe bucket space), or `invalid_key` (400). Internal forwarding is excluded. |
| `wasmkeep_rate_limit_active_keys` | gauge | Retained client buckets in this process, bounded by 4,096 per app and 65,536 per process. |

These fixed-label series never contain an IP or header value. Rising
`capacity` means new identities cannot obtain buckets without resetting
existing quotas. Rising `quota` means configured allowances were spent.
Inspect the edge and the policy before raising limits. Budgets and
counters reset on restart; quotas are per node, not a cluster-wide total.
Clients receiving 429 should respect `Retry-After`.

## Event work (fuel)

`wasmkeep_event_fuel` measures guest work independently of CPU speed and
scheduling. It uses [Wasmtime's fuel model](https://docs.wasmtime.dev/examples-interrupting-wasm.html)
and version 50.0.5's default fuel costs, not native CPU
instructions: most Wasm operators cost one unit, some cost zero, and bulk
operations have their own costs. Compare the same component and Wasmtime
version; rebuilding a language runtime or changing guest inputs, clock-based
branches or garbage collection can change the work. SQL, network, storage
and other host work consume no guest fuel. Compare fuel with event duration
to distinguish more guest work from slower host operations.

Every store starts with `u64::MAX` fuel, replenished before each actor event
(including initialization, fetch, alarms and WebSocket callbacks). There is
no fuel limit or fuel-driven yielding policy. Even at a trillion units per
second an event would need over 200 days to exhaust that allowance; the
existing CPU and wall limits remain in force. The epoch ticker, CPU clocks,
budget checks and yield behavior are unchanged. Fronts are not actor
classes and do not populate this histogram: each front request's fuel, from
its instantiation on, goes to `wasmkeep_front_fuel`, beside its CPU time in
`wasmkeep_front_cpu_seconds`.

Fuel is read after the event, including guest post-return. Failed events
can be undercounted: Wasmtime can keep unflushed fuel in a register when an
epoch check or another instruction traps. Do not use this histogram for
billing or interpret a low sample as proof that a failed event did little
work. The CPU-budget trap counter remains authoritative for budget failures.

Mean work per event by class and kind:

```promql
sum by (tenant, app, class, kind) (rate(wasmkeep_event_fuel_sum[5m]))
/
sum by (tenant, app, class, kind) (rate(wasmkeep_event_fuel_count[5m]))
```

`RuntimeConfig::measure_fuel` controls engine instrumentation (on by default).
`CpuMeter::reset_event(&mut store)` starts a fresh event and
`CpuMeter::fuel_used(&store)` reads its work for tests (`None` when disabled).
The component cache distinguishes instrumented engines from uninstrumented
ones; enabling metering requires compiling their components again.

### Meter overhead and room ceilings

The local counter measurement used the existing `actors` Criterion bench,
`actor/warm --quick`, on an AMD Ryzen 9 7950X, with the entire process
pinned to core 0 and four Tokio workers. Three pairs alternated fuel off/on and on/off in the same
binary, without a burner or another test running. The
[raw measurements](../bench/results/2026-11-20-37aa6f2-event-fuel.csv) identify
an uncommitted event-fuel worktree based on `37aa6f2`, not a released version.
Median paired overhead was **1.22% in event duration** (pair range
0.98–1.24%) and **1.07% in HTTP time** (0.84–1.14%). Mean event duration was
about 32.55 microseconds off and 32.95 microseconds on. This small counter
is not a guarantee for compute-heavy guests or embedded JavaScript engines;
measure those separately. The measured result is below the 5% threshold
for making instrumentation opt-in.

Reproduce a pair with no other heavy workload running:

```bash
env -u WASMKEEP_BENCH_FUEL WASMKEEP_BENCH_REPORT_EVENT_TIME=1 taskset -c 0 cargo bench \
  -p wasmkeep-server --bench actors --locked -- actor/warm --quick
WASMKEEP_BENCH_FUEL=1 WASMKEEP_BENCH_REPORT_EVENT_TIME=1 taskset -c 0 cargo bench \
  -p wasmkeep-server --bench actors --locked -- actor/warm --quick
```

The bench explicitly enables fuel only with `WASMKEEP_BENCH_FUEL`; ordinary
runtime construction still defaults to metering on. Its optional report
prints the fetch event duration sum/count, separately from HTTP time.

Room tests compare each series' finite fuel bucket with its total count:
**every event**, including initialization, must fit the ceiling; a small
average cannot hide one expensive event. They also require zero CPU-budget
traps. Nextest isolates processes, so the process-wide metrics belong to
that test. Build `examples/ts-big-room` with `npm ci`, `npm run build`
and `npm run build:starlingmonkey` first. Use `WASMKEEP_REQUIRE_LANGS=1`
when calibrating so missing components fail instead of skipping.

The `fuel calibration` lines printed with `--success-output immediate`
show the smallest bucket containing every event of each class/kind.
Choose a ceiling at least twice the largest observed bucket, rerun with
`taskset -c 0`, then with a burner pinned to that same core (one test and
one burner only; stop the burner by its PID). Recalibrate after changing
the component, its embedded language runtime, or Wasmtime. These bounds
are regression checks for this workload, not universal instruction limits.

| Workload | Observed upper bucket (unpinned) | Ceiling per event |
| --- | ---: | ---: |
| Rust 500-socket fanout | 5,000,000 | 10,000,000 |

Fuel does not remove the original 50 ms CPU limit from these tests: they run one
at a time.

## Traces

Tracing is off by default. `wasmkeep serve --otlp-endpoint http://collector:4318`
exports OTLP over HTTP with protobuf to the collector's standard traces path. `--trace-sample 0.01`
(the default) samples one percent at random of everything that starts a
trace on a node: a request from outside, an alarm, and each socket
message or close. With `--node-file`, set `otlp-endpoint`, `trace-sample`
and `trace-trust-incoming` under [`[process]`](reference/node-file.md#fields).
The three trace flags conflict with `--node-file`. Collector credentials belong in
`OTEL_EXPORTER_OTLP_HEADERS`, not the node file.

An incoming `traceparent` keeps its trace id. Its sampled flag is ignored
unless `--trace-trust-incoming` is set; with that flag both sampled and
unsampled decisions are honoured. Use it only behind a proxy whose sampling
you control: the decision a node takes from a client this way travels with
the trace, so one node run with the flag passes a client's sampled flag
on to every node the request reaches, whether or not they have the flag.
Guests receive their event or front context as an ordinary
`traceparent` header, unless adding it would take the client's part of
the request head past the head limits (64 KiB, 100 fields): the request
then goes on as the client sent it. On `actors.call` the host sets the
header from the calling event, replacing a guest's own. With tracing off,
headers pass through unchanged.

Spans cover HTTP requests, front execution, actor events (including wake-up)
and their bucket requests. Background maintenance is not traced. Attributes
include actor names but no request paths, query strings, headers, bodies or
bucket keys; a method outside the standard ones reads `other`.

**The witness's calls** (ADR 0046). Inside a sampled trace, each witness
call a node makes (an owner's append, a takeover's seal or landing) has a
`witness` span naming the call, the store's node and the answer
(`held`, `ok`, `no_room`, `failed`, or `no_answer`); its duration is the
round trip. A landing told in the background after an upload belongs to no
trace and has no span. No segment bytes and no actor state are recorded,
and nothing is added to the call itself.

**Across nodes.** A request that crosses nodes is one trace. Each
`actors.call` has a `call` span, and each request a node sends to another
(a forward, a relayed WebSocket upgrade, a call, a placed request, an
alarm hand-off or a take made inside a trace) has a `hop` span naming
both nodes; the receiving node's `request` span is its child. The first
node of a trace decides whether it is sampled and the others follow, so
a sampled trace has its spans from every node and an unsampled one has
none anywhere. A node follows only nodes that have tracing on too (they
say so in their heartbeat): run every node with the same tracing
settings. With tracing on at some nodes only, traces stop or split at those nodes. A forward whose
head has no room for the header (see above) starts a new trace at the
owner. Nothing about a hop's signature changes
([ADR 0044](adr/0044-traces.md#3-on-a-hop)).

Export uses a bounded queue of 2,048 spans, batches of up to 256, a two-second
export timeout and a three-second shutdown flush. A slow collector never
blocks a request. The exporter follows no redirect and takes no proxy from
the environment, and sends spans uncompressed
(`OTEL_EXPORTER_OTLP_COMPRESSION` is ignored, with a warning). Watch `wasmkeep_trace_spans_dropped_total` and
`wasmkeep_trace_exports_total{outcome="ok"|"error"}`. Export failures log
at most once a minute.
