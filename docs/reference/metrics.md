# Metrics reference

Every number on a node's metrics page, with its labels and what it tells you.
Search this page for a name. To switch the page on, and for the few numbers to
watch, read [Monitoring](../operate/monitoring.md).

## Reading the tables

- **app** in the Labels column stands for two labels, `tenant` and `app`. A
  node that serves several apps has one series for each. Classes given on the
  command line belong to `default/default`.
- A histogram `x` is served as `x_bucket`, `x_sum` and `x_count`.
- Counters start at zero with the process. Read them with `rate()` or
  `increase()`.
- A counter whose label values are fixed is there from the start, at 0. So you
  can test a query before anything has happened. Series with a `class` label
  appear at the first event of the class.
- Labels never hold an actor's name.
- `wasmkeep_info` adds the app and version to a series that has neither. This
  works only where each process serves one app:

```promql
wasmkeep_actors_resident * on (instance) group_left (tenant, app, version) wasmkeep_info
```

## Node

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_info` | gauge | `version`, app, `node` | Always 1: the version that runs and the app. `node` is the node id, in a cluster only. |
| `wasmkeep_ready` | gauge | none | 1 when `/_wasmkeep/ready` answers 200. With several apps: 0 when an app that runs is not ready. An app that does not run shows in `wasmkeep_app_up`. |
| `wasmkeep_not_ready` | gauge | `reason` | 1 for the reason why the node is not ready, 0 for all others. [What each reason means](../operate/troubleshooting.md#node-not-ready). |
| `wasmkeep_app_up` | gauge | app | 1 for an app that runs. 0 when its start failed or is under way, or when it was deleted. The log says why. |
| `wasmkeep_app_start_failures_total` | counter | app | Failed starts of the app. The node tries again after 1 s, then at most a minute apart. |
| `wasmkeep_classes` | gauge | none | Actor classes served. |
| `wasmkeep_actors_resident` | gauge | none | Actors in memory now. |
| `wasmkeep_restored_actors_waiting` | gauge | none | Actors brought back by `wasmkeep actor restore` that still answer 503 here. Each waits about 31 s. |
| `wasmkeep_cpu_budget_exceeded_total` | counter | none | Guest calls stopped because they used up their CPU budget. |
| `wasmkeep_runtime_schedule_lag_seconds` | histogram | none | How late the node runs work that is ready. Near zero is healthy. High means the node is short of CPU. |
| `wasmkeep_allocator_trims_total` | counter | `released` (`true`, `false`) | Times the node asked glibc to give memory back, by whether glibc released any. |
| `wasmkeep_allocator_trim_seconds` | histogram | none | Time of each of those calls. |
| `wasmkeep_log_lines_dropped_total` | counter | none | Lines of the node's log that were lost: its queue was full, or stderr refused them. |
| `wasmkeep_guest_log_lines_total` | counter | none | Lines printed by actors that reached the log. |
| `wasmkeep_guest_log_dropped_total` | counter | none | Lines printed by actors that were dropped over the [line rate](../operate/monitoring.md#what-actors-print). |
| `wasmkeep_trace_spans_dropped_total` | counter | none | Trace spans dropped because the export queue was full. |
| `wasmkeep_trace_exports_total` | counter | `outcome` (`ok`, `error`) | Batches of spans sent to the collector. A timeout is an `error`. |

## Live app usage

Use these to compare apps, or to share out costs. They are there from the first
scrape for each configured app. A restart resets them;
[`wasmkeep app usage`](../operate/monitoring.md#saved-app-usage) keeps totals.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_app_requests_total` | counter | app | Requests from outside, upgrade attempts, static assets and file links included. Counted once, on the node that the client reached. |
| `wasmkeep_app_guest_seconds_total` | counter | app, `kind` (`actor`, `front`) | Time spent running guest code. Waiting for the host is not in it. |
| `wasmkeep_app_sql_seconds_total` | counter | app | Time spent in the guest's SQLite statements, failed ones included. |
| `wasmkeep_app_resident_actor_seconds_total` | counter | app | Time in memory, summed over actors. Two actors for one second add two seconds. |
| `wasmkeep_app_bucket_requests_total` | counter | app, `operation` | Bucket calls for the app's keys. |
| `wasmkeep_app_bytes_total` | counter | app, `peer`, `direction` (`sent`, `received`) | Bytes, seen from the node. |

The average number of actors in memory over five minutes, by app:

```promql
sum by (tenant, app) (rate(wasmkeep_app_resident_actor_seconds_total[5m]))
```

What is counted:

- **Requests:** refusals count too, once the request has reached an app that
  runs. With an app request limit, each channel subscription counts as one.
  Health checks, calls between actors, calls of the front and alarms do not
  count.
- **Guest and SQLite time:** CPU time on Linux and macOS, elapsed time
  elsewhere. Very short runs of guest code use elapsed time everywhere, so a
  busy machine can raise the figure a little.
- **Bytes by `peer`:** `client` is HTTP bodies and WebSocket messages, without
  headers, framing or TLS. `service` is HTTP bodies of the guest's outbound
  requests. `connector` is everything on a database or broker connection, TLS
  included. `bucket` is object contents.
- **Bucket work of no app**, such as node leases, has `tenant=""` and
  `app="unattributed"`. Hidden from the node: retries and extra listing pages
  inside the S3 library, and downloads by signed link.
- With `--cluster-plaintext accept`, a client can fake the headers of a forward
  and so escape the count.

## App limits

For apps with [limits in the node file](node-file.md#request-and-actor-limits).
Look at each node on its own: a node with tokens left cannot help one that has
none.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_app_requests_per_second` | gauge | app | Requests that the app earns per second on this node. Only for apps with a rate limit, as are the next two. |
| `wasmkeep_app_request_burst` | gauge | app | The most it can save up, and what it starts with. |
| `wasmkeep_app_limit_refusals_total` | counter | app, `reason` (`request_rate`) | Requests, upgrades and subscriptions refused by that limit. |
| `wasmkeep_app_actor_cpu_budget_seconds` | gauge | app | Guest CPU allowed for each actor event. |
| `wasmkeep_app_sql_cpu_budget_seconds` | gauge | app | SQLite CPU allowed for each actor event. |
| `wasmkeep_app_sql_slots` | gauge | app | SQLite calls allowed at once. Only for apps with `max-sql-in-flight`, as are the next four. |
| `wasmkeep_app_sql_slots_in_use` | gauge | app | Slots taken now, work that waits for a thread included. |
| `wasmkeep_app_sql_waits_total` | counter | app | Calls that had to wait for a slot. |
| `wasmkeep_app_sql_wait_seconds_total` | counter | app | Time they waited, cancelled waits included. |
| `wasmkeep_app_sql_wait_timeouts_total` | counter | app | Waits that lasted until the event's deadline. The event is then cut. |

## Refused requests

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_admission_refused_total` | counter | `reason` | Requests, WebSocket upgrades and actor calls that the node refused. Counted once, by the node that answered. Alarms are not in it. An actor call with `unavailable` may have run in part: the others did not run. |
| `wasmkeep_admission_unavailable_total` | counter | `cause` | Why a request or call got `unavailable`. |
| `wasmkeep_rate_limit_requests_total` | counter | `outcome` | Decisions of a project's [ingress limits](project-file.md#limitsname): `admitted`; `quota` (429, limit reached); `capacity` (429, no room to remember one more client); `invalid_key` (400). |
| `wasmkeep_rate_limit_active_keys` | gauge | none | Clients remembered for those limits: at most 4,096 for each app and 65,536 for the process. |
| `wasmkeep_requests_abandoned_total` | counter | none | Requests and calls not run because the caller had left while they waited. Large or streamed requests are not checked. |
| `wasmkeep_slow_routes_cut_total` | counter | none | Requests, calls, sockets and alarms that gave up after 250 ms on finding out who holds their actor, because 512 on the node, or 64 for the actor, already waited longer. They still run, more slowly. Rising: a slow bucket under load. |

**Reasons of `wasmkeep_admission_refused_total`:**

| `reason` | Status | Why |
|---|---|---|
| `access` | 403, or 404 for an `existing` class | The class's access rule. Rising: a client or a link aims at an actor that it may not reach. |
| `capacity` | 503 | No room for one more actor in memory, or a socket limit. See [Is the node full?](../operate/monitoring.md#is-the-node-full) |
| `overloaded` | 429, or 503 for a WebSocket | The actor's queue is full. |
| `unavailable` | 503 | The node cannot run the actor now. The next table says why. |
| `wrong_app` | 503 | Another node sent a request for another app. Two apps share a cluster port, or a front door mixes them up. |
| `moving` | 503 | A WebSocket for an actor that is moving away. Normal during a drain or a rolling restart. |

A 503 while an actor changes nodes is not a refusal, and is not counted.

**Causes of `wasmkeep_admission_unavailable_total`.** The first of each cause in
a minute is logged at WARN with the actor and the reason.

| `cause` | Why |
|---|---|
| `unconfigured` | A required value is not set. |
| `existence` | The node could not check whether an actor of an `existing` class is there. |
| `ownership` | Who holds the actor cannot be settled now: the bucket, this node's lease, or a delete that is still being finished. |
| `refused` | This node refuses the app's actors: its secrets, a deleted app, or a storage format that other nodes lack. |
| `deploy` | The actor already ran a newer deploy than this node has. |
| `activation` | The actor's start was cut. |
| `restored` | The actor was [restored a moment ago](../operate/actor-data-access.md#while-a-restored-actor-waits). |
| `late` | A call that was sent more than 30 s ago, or by an actor that this node lost meanwhile. Not run. |
| `stopping`, `init` | The node is stopping, or the actor's state could not be created. Not run. |
| `cut`, `trapped`, `no_response`, `panicked`, `interrupted` | Actor calls only. The event ran and gave no answer: stopped by the host, trapped, returned nothing, panicked, or the node stopped. **It may have run in part.** |

## Sockets and channels

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_websockets_open` | gauge | none | WebSockets of actors on this node, closing ones included. |
| `wasmkeep_socket_sessions` | gauge | none | All socket sessions of the process: also relays to other nodes, and upgrades still opening. |
| `wasmkeep_socket_limit_requested` | gauge | none | Sessions you asked for. |
| `wasmkeep_socket_limit_effective` | gauge | none | Sessions that the open-files limit allows. |
| `wasmkeep_socket_actor_limit_requested` | gauge | none | Sockets for each actor, as asked for. |
| `wasmkeep_socket_actor_limit_effective` | gauge | none | Sockets for each actor, within the app and process limits. |
| `wasmkeep_socket_queued_bytes` | gauge | none | Bytes waiting for slow clients. |
| `wasmkeep_socket_queued_bytes_limit` | gauge | none | The most that may wait (`--max-queued-bytes-per-node`). |
| `wasmkeep_socket_queue_refused_total` | counter | `scope` | Messages refused with backpressure, by the [ceiling](socket-limits.md#queued-bytes) that was reached: `socket`, `client` (one address), `app`, `process`, `channel`. |
| `wasmkeep_websocket_owner_closes_total` | counter | `reason` | WebSockets closed with 1012 because the actor left this node; clients reconnect. `lease_lapse`, `drain`, `move`: as named. `event`, `sweep`: the node found another owner. These two stay near zero. |
| `wasmkeep_websocket_sweep_reads_total` | counter | none | Bucket reads that check who owns the rooms with sockets here, once a minute. |
| `wasmkeep_websocket_sweep_unreadable_total` | counter | `read` (`owner`, `parked`) | Records that this check could not read. Above 0: a record in the bucket is damaged. |
| `wasmkeep_parked_records` | gauge | none | Rooms that sleep here with their WebSockets open. They wake on this node. |
| `wasmkeep_parked_wakes_total` | counter | none | Wakes of such rooms. |
| `wasmkeep_parked_releases_total` | counter | `reason` (`last_socket`, `drain`, `move`, `lapse`, `stop`) | Such rooms given up: the last socket closed, a drain, a move, a lost lease or a clean stop. |
| `wasmkeep_write_idle_cuts_total` | counter | none | Connections closed because the client stopped reading its answer for the [write-idle limit](security.md#limits-at-a-glance). |

Channels are several actors over one WebSocket
([ADR 0050](../adr/0050-channels-several-actors-over-one-websocket.md)):

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_channel_sockets` | gauge | none | WebSockets that carry channels. |
| `wasmkeep_channels` | gauge | `leg` (`local`, `relayed`) | Channels open now, to an actor here or on another node. |
| `wasmkeep_channel_handshakes_total` | counter | `outcome` (`accepted`, `refused`, `off`, `draining`) | Clients that offered channels. `off`: channels are turned off on this node. |
| `wasmkeep_channel_subscribes_total` | counter | `outcome` | How a subscribe ended: `open`; `refused` by the front or the actor; `path` not allowed; `duplicate`; `rate` limit; `capacity`; `unavailable` actor or node; `cancelled` by the client. |
| `wasmkeep_channel_closes_total` | counter | `reason` | Why a channel ended: `client`; `actor`; `moved` (1012); `stalled` (no credit for 60 s) or `slow`, a client that stopped reading; `credit`, a client that sent too much; `budget`, the node short of room; `socket` closed. |
| `wasmkeep_channel_socket_closes_total` | counter | `reason` | Why the socket ended: `protocol` (bad frame), `control` (too many control frames), `idle`, `going` (drain, stop or new front), `transport`. |

## Events and actors

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_events_total` | counter | app, `class`, `kind` (`request`, `alarm`, `websocket`, `init`), `outcome` (`ok`, `failed`) | Events run. `failed`: trapped, stopped by the host, or the handler returned an error. No metric splits traps by reason; the log does. |
| `wasmkeep_event_duration_seconds` | histogram | app, `class`, `kind` (`fetch`, `alarm`, `websocket`, `other`) | How long the handler ran, waiting for the host included. `fetch` is HTTP and actor calls. |
| `wasmkeep_event_fuel` | histogram | app, `class`, `kind` (same) | Guest work in Wasmtime [fuel](#fuel), whatever the speed of the machine. |
| `wasmkeep_event_cuts_total` | counter | `reason` | Events stopped by the host: `wall` (too long), `lease` (the node lost the actor), `replica` (its writes could not be saved), `stop`. |
| `wasmkeep_mailbox_wait_seconds` | histogram | app, `class` | How long an accepted event waited for its turn. |
| `wasmkeep_mailbox_host_work_seconds` | histogram | app, `class`, `work` | Time the host kept an actor busy outside its handler. [The kinds of work](#work-of-the-host). |
| `wasmkeep_instantiate_seconds` | histogram | none | Time to create an actor's instance: the cost of a wake. |
| `wasmkeep_wakes_total` | counter | none | Actors brought into memory. |
| `wasmkeep_hibernations_total` | counter | none | Actors that left memory. Both high: the idle timeout may be too short. |
| `wasmkeep_durable_write_seconds` | histogram | none | How long `exec-durable` took. In a `gated` class it returns at the local commit: read `wasmkeep_gated_answer_wait_seconds` instead. |
| `wasmkeep_actor_deletes_total` | counter | `how` (`self`, `self_durable`, `operator`, `expired`) | Actors deleted: by themselves, by `wasmkeep actor delete`, or by [idle expiry](../operate/cluster-operations.md#idle-expiry). |
| `wasmkeep_actor_delete_failures_total` | counter | `how` (same) | Deletes that failed. The data stays. Rising: the bucket refuses writes. |

### Alarm deliveries

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_alarm_deliveries_total` | counter | app, `class`, `outcome` | How a delivery ended. `ran`: the alarm ran. `stale`: the alarm had moved or was cleared. `duplicate`: already run here. `deferred`: not now, for example another node owns the actor or the bucket does not answer. |
| `wasmkeep_alarm_stale_hints_total` | counter | app, `class` | Cleanups after a stale delivery, failed ones included. |
| `wasmkeep_alarm_admission_retries_total` | counter | none | Deliveries put off because the node or the actor's queue was full. |
| `wasmkeep_alarm_dropped_deliveries_total` | counter | none | Deliveries lost when the actor failed to start or its event stopped. Tried again up to six times, then at the next event or sweep. |

Each `stale` delivery costs bucket requests. This ratio should be near zero:

```promql
sum by (tenant, app, class) (rate(wasmkeep_alarm_deliveries_total{outcome="stale"}[5m]))
/
sum by (tenant, app, class) (rate(wasmkeep_alarm_deliveries_total{outcome="ran"}[5m]))
```

### Work of the host

Values of `work` in `wasmkeep_mailbox_host_work_seconds`:

| `work` | What the host did |
|---|---|
| `restore` | Took the actor over, read it from the bucket and prepared it. |
| `stale_alarm_hint` | Cleaned up after a stale alarm. |
| `complete_uploads` | Finished uploads in the background. |
| `snapshot_copy` | Copied the database of a batched actor for a snapshot. Grows with its size. |
| `flush_to_barrier` | Flushed writes to the bucket. |
| `hibernate` | Put the actor to sleep. |
| `other` | The rest: strict writes to the bucket, batched work between events, alarm records, moves, deletes. |

### Fuel

Fuel counts guest instructions, mostly one unit each. It does not depend on the
machine's speed or load. More fuel means that the guest did more; the same fuel
over a longer time means a slower host or machine.

Compare only the same component on the same Wasmtime version. A failed event can
be undercounted. Do not bill by fuel. Mean fuel of an event:

```promql
sum by (tenant, app, class, kind) (rate(wasmkeep_event_fuel_sum[5m]))
/
sum by (tenant, app, class, kind) (rate(wasmkeep_event_fuel_count[5m]))
```

## Node leases and heartbeats

A node writes its lease, also called its heartbeat, to the bucket every few
seconds. Other nodes read it. [How it works](../operate/cluster.md).

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_node_lease_writes_total` | counter | none | Lease writes that reached the bucket. |
| `wasmkeep_node_lease_failures_total` | counter | none | Lease writes that failed or timed out. After two in a row the lease can run out: the node is then not ready and gives its actors up. Alert on the first. |
| `wasmkeep_node_lease_write_milliseconds` | histogram | none | Time of one lease write. A timeout counts as the time allowed, 2 s by default. |
| `wasmkeep_node_lease_conflicts_total` | counter | `found` (`landed`, `unchanged`, `older`) | Lease writes refused by the bucket though the lease is still ours. One alone is harmless. `older` again and again: look at the clock. |
| `wasmkeep_heartbeat_age_milliseconds` | histogram | none | Age of the other nodes' heartbeats when read. A node is trusted up to 10 s by default. A 99th percentile near that: the bucket is too slow. |
| `wasmkeep_heartbeat_read_milliseconds` | histogram | none | Time of one read of another node's heartbeat. |
| `wasmkeep_heartbeat_read_failures_total` | counter | none | Such reads that failed. |
| `wasmkeep_heartbeat_early_reads_total` | counter | none | Heartbeats read early because trust in them was about to end. Zero on a healthy bucket. |
| `wasmkeep_listing_seconds` | histogram | none | One round of reads of all heartbeats. Near 10 s, nodes begin to refuse each other. |
| `wasmkeep_clock_offset_milliseconds` | gauge | `to` (`bucket`, `nodes`) | How far this node's clock is ahead of the bucket's and of the other nodes', to about half a second. Behind is negative. `nodes` beyond 1,500: fix the machine's time service. Only `bucket` far off: the bucket's clock is wrong. Absent while not known. |
| `wasmkeep_node_fences_total` | counter | none | Dead or cut-off nodes that this node shut out. |
| `wasmkeep_node_hellos_total` | counter | none | Nodes that announced their start to this one. |
| `wasmkeep_node_lease_removals_total` | counter | `outcome` | Cleanup of old leases, by one node of the app. `removed`, `fenced`, `ended`: done. `changed`: a node started under that id. `unfinished`, `failed`: tried again. `named`: kept, since an actor's record still names that node. |
| `wasmkeep_lease_reads_behind_total` | counter | none | Old lease contents that the bucket returned, read again. |
| `wasmkeep_lease_reads_stale_total` | counter | none | Decisions on ownership refused because three reads were all behind. |
| `wasmkeep_lease_reads_unpinned_total` | counter | none | Times the node fell back to an older lease because no read confirmed the newer one: a clock ran ahead or stepped back. |

## Failovers

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_failovers_total` | counter | none | Actors taken from a node that died, was cut off, or stopped without letting them go. Counted on the node that took them. A normal hand-over is not in it. Near zero outside incidents. |
| `wasmkeep_failover_waits_total` | counter | `kind` (`request`, `websocket`), `outcome` | Requests kept until an actor could be taken over, in place of a 503 at once. Outcomes below. |
| `wasmkeep_takeover_seconds` | histogram | `step` (`fenced`, `taken`) | Time from the moment that a dead node's actors were free (15 s after its last lease write) until this node fenced it, and took each actor. A long `taken` can just be an actor that nobody called. |
| `wasmkeep_releases_after_lapse_total` | counter | none | Actors that this node released after its own lease ran out. They move without a fence or a failover count. A lower bound. |
| `wasmkeep_forwards_total` | counter | `kind` (`request`, `websocket`, `call`) | Requests, sockets and calls sent to the node that holds the actor. |
| `wasmkeep_early_objects_total` | counter | `outcome` (`read`, `used`, `dropped`) | Actor data read while its node was only suspected dead, and whether it was of use. Many `dropped`: wasted requests. |

**Outcomes of `wasmkeep_failover_waits_total`:**

| `outcome` | What the caller got |
|---|---|
| `served` | An answer from this node, which took the actor. |
| `forwarded` | An answer from another node, which took it first. |
| `owner_alive` | An answer from the owner, which came back. |
| `expired` | 503: the wait ran out. It is shorter than the takeover (`--failover-wait-secs`), or no node could fence the dead one. |
| `over_cap` | 503 at once: this node already kept a quarter of its connection limit, or 64 requests for that actor. |
| `shutdown`, `lease_lost` | 503: this node began to stop, or lost its lease. |
| `left` | Nothing: the client left, and the request never ran. |
| `answered_other` | Another answer: the node was full, the takeover failed, or an access rule refused it. |

## Calls between nodes

[What a refused signature means](../operate/troubleshooting.md#signature-refusals).

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_signatures_bad_total` | counter | none | Calls that claim to come from a node, with a signature that does not hold. Should stay at 0. Rising: a clock off by over a minute, two clusters that share addresses, or somebody probing. |
| `wasmkeep_signatures_before_start_total` | counter | none | Calls signed before this node started; the sender signs again. A few after a start are normal. A steady rise: a node's clock is behind, or replays. |
| `wasmkeep_signatures_refused_full_total` | counter | `record` (`calls`, `control`, `ingress`) | Calls refused because the record of used signatures was full (500,000, 50,000 and 4,096). |
| `wasmkeep_signatures_public_dropped_total` | counter | none | Signed calls on the public port, refused anyway, that could not be recorded. Rising: somebody holds the cluster secret, or a node calls the wrong port. |
| `wasmkeep_unverified_markers_refused_total` | counter | none | Requests refused with 503 because they carry a node's marker for a take or an alarm hand-off without proof. |

## HTTPS and certificates

For the [HTTPS port](../deploy/https.md).

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_https_connections_total` | counter | `outcome` (`ok`, `failed`, `timed_out`, `address_full`) | Connections, by how the handshake ended. `timed_out`: 10 s. `address_full`: the client's address holds too many (`--max-connections-per-address`). |
| `wasmkeep_https_certificate_end_seconds` | gauge | `name` | When the certificate ends, as Unix time. Alert at 14 days. |
| `wasmkeep_https_certificate_refused` | gauge | `name` | 1 while the node refuses a new certificate from its files or the bucket. It serves the one before. The log says why. |
| `wasmkeep_certificate_orders_total` | counter | `name`, `outcome` (`ordered`, `failed`) | Certificates that this node ordered. One node does it for all. |
| `wasmkeep_certificate_order_failures` | gauge | `name` | Failed orders in a row, on any node. `wasmkeep cluster status` says why. |

## Placement

A node that wakes an actor can send it to a lighter node
([how it scales](../operate/failover-and-scaling.md)).

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_placement_fill` | gauge | app, `kind` (`residents`, `sockets`) | How full this node is, in thousandths. |
| `wasmkeep_placements_total` | counter | app, `kind` (`request`, `call`), `outcome` | Wake-ups sent to a lighter node. `placed`: it answered. `refused`, `unsent`: run here instead. `failed`: it may have run there, and the caller got an error. |
| `wasmkeep_placements_received_total` | counter | app, `outcome` | Wake-ups received. `acquired`: run here. `fuller`, `returned`, `apart`, `refused`: sent back, since this node was not the lighter one, had just sent one there, holds the actor's companion, or could not. |
| `wasmkeep_placement_kept_total` | counter | app, `reason` | Wake-ups kept here. `floor`: the node is nearly empty. `band`: not 25% fuller than the other. `budget`: enough sent for now. `no_candidate`: no node takes them. `unsigned`: no proof could be sent. |
| `wasmkeep_placement_apart_total` | counter | app, `outcome` (`sent`, `alone`) | Actors kept apart from a companion, such as a room and its pusher. `alone`: no other node could take it. |
| `wasmkeep_placement_spread_total` | counter | app, `outcome` | Parts of a big room spread over the nodes. `sent` to its home; `here`; `home`: a socket relayed to its home; `home_failed`: woken here instead. |

How to read them:

- Only `floor` and `band`: the nodes are level. All is well.
- `acquired` rising on a new node: it is filling up.
- `refused` or `fuller` rising steadily: heartbeats are late. Look at
  `wasmkeep_listing_seconds`.
- `failed`: callers got a 503. The chosen node died meanwhile.
- `no_candidate` with uneven fills: the others run with `--no-placement`, or
  their heartbeats are old.

### Moves of running actors

Parts of a big room go back to their home node after a restart
(`wasmkeep_rebalance_*`). With `--rebalance-by-load`, off by default, running
actors leave a node that stays too full (`wasmkeep_load_moves_*`,
[ADR 0057](../adr/0057-moving-running-actors-by-load.md)).

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_rebalance_misplaced` | gauge | app | Parts of big rooms here whose home is another node. 0 once a restart has settled. |
| `wasmkeep_rebalance_moves_total` | counter | app, `outcome` | Moves home. `moved`; `taken_elsewhere`: another node was first; `busy`: tried again later; `failed`: the home refused or did not answer. |
| `wasmkeep_rebalance_sockets_closed_total` | counter | app | Sockets closed with 1012 by these moves. Clients reconnect. About 500 at most in each period, shared with moves by load. |
| `wasmkeep_rebalance_paused` | gauge | app, `reason` | 1 for the reason why moves are paused: `off`, `draining`, `not_serving`, `versions` (two versions run), `lease`. |
| `wasmkeep_load_moves_above_seconds` | gauge | app | How long this node has been too full. Moves start after 300 s. |
| `wasmkeep_load_moves_started_total` | counter | app | Moves by load started. |
| `wasmkeep_load_moves_total` | counter | app, `outcome` (`moved`, `taken_elsewhere`, `busy`, `failed`) | Moves by load that ended. |
| `wasmkeep_load_moves_kept_total` | counter | app, `reason` | Why a move was held back. `no_target` or `share` rising: there is no node to send to. The rest pass by themselves: `rate`, `in_flight`, `sockets`, `rest` (moved in the last 600 s), `young` (here under 300 s), `event`, `held`, `pool`. |
| `wasmkeep_load_moves_paused` | gauge | app, `reason` | 1 for the reason why moves by load are paused: the five above, `unknown` (a node's load is not known), `homing` (moves home go first). |
| `wasmkeep_load_moves_sockets_closed_total` | counter | app | Sockets closed with 1012 by moves by load. |

## Bucket requests

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_bucket_requests_total` | counter | `operation`, `status`, `family` | Requests to the bucket. |
| `wasmkeep_bucket_request_seconds` | histogram | `operation`, `status` | Time of each request. For a `get`, until its body begins. |
| `wasmkeep_bucket_first_byte_seconds` | histogram | none | Time from sending an attempt to the headers of its answer. |
| `wasmkeep_bucket_connections` | gauge | none | HTTP/1 connections to the bucket believed open. 0 with HTTP/2 or with the [preference for fast connections](../deploy/buckets.md#slow-connections-to-the-bucket) off. |
| `wasmkeep_bucket_slow_connections_closed_total` | counter | none | Idle connections closed because they answered slowly. |

- `operation`: `get`, `head`, `put`, `delete`, `list`, `copy`, `rename`,
  `multipart`.
- `status`: `ok`; `not_found` and `precondition`, which are part of normal work;
  `error`, which is not: no answer, refused credentials, throttling or a server
  error. **Watch `error`.**
- `family` is what the key holds: `nodes` (leases), `control` (drains),
  `formats`, `usage`, `apps` (deploys and secrets), `assets`, `wal`,
  `snapshot`, `history`, `owners` (who holds an actor), `leases`, `alarms`,
  `moves`, `deletes`, `restores`, `ended`, `blobs` (files), `other`.
  `sum by (family)` of a rate shows what each part costs.

A listing usually counts once, however many pages it took. S3 and R2 bill each
page of 1,000 keys. So your bill can show more listings than this page.

## Restores, snapshots and history

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_restore_failures_total` | counter | none | Restores of an actor that did not finish. The caller got a 503 and the next request tries again, or a 500 if the history or the local disk is broken. Rising with a healthy bucket: a damaged history, or an actor too slow to restore. The log line `restore failed` names it. |
| `wasmkeep_restore_part_seconds` | histogram | `part` (`tail`, `list`, `read`, `whole`) | Where a restore spends its time: fetching writes from a witness, listing, reading and applying, and all of it. `list` grows with the writes kept, not with the database. |
| `wasmkeep_restore_read_seconds` | histogram | none | One object read by a restore, retries included. |
| `wasmkeep_restore_late_objects_total` | counter | app | Uploads that arrived after their node had lost the actor, left out of a restore. No confirmed write is in them. Nothing to do. |
| `wasmkeep_restore_left_out_objects_total` | counter | app | Objects that an encrypted app no longer accepts, left out of a restore. Any rise: the log names the object, and `wasmkeep cluster verify` finds them all. |
| `wasmkeep_snapshot_upload_failures_total` | counter | none | Snapshots that the bucket did not confirm. A periodic one loses nothing and is tried again, but restores are slower until one succeeds. Rising: the bucket refuses or stalls large uploads. |
| `wasmkeep_history_collected_total` | counter | none | Old history objects deleted from the bucket. |
| `wasmkeep_history_collect_failures_total` | counter | none | Cleanups that failed. Rising: the bucket refuses deletes, and grows. |
| `wasmkeep_ownership_anchors_total` | counter | app, `outcome` (`written`, `failed`) | Ownership records written once more, for safety, before an actor ran. After `failed` the caller got a 503. Rising: the bucket refuses writes. |
| `wasmkeep_unproven_actors` | gauge | app, `state` | Sleeping actors that a backup marks as provisional. One node goes over them every half hour. `waiting`: still to do. `witness`: settled at the actor's next wake. `stuck`: its restore failed, the log says why, tried again a day later. |
| `wasmkeep_proved_actors_total` | counter | app, `outcome` (`stamped`, `elsewhere`, `later`, `stuck`, `failed`) | Actors taken for that work. |

`wasmkeep_unproven_actors` at 0 does not prove that no actor is provisional. It
leaves out actors with a very long name, those without an ownership record, and
those whose last node may still hold its lease. `backup create` counts them all.
The node that does this work keeps a local copy of each actor, and pauses while
its disk has less than 5 GiB or 10% free, whichever is more.

### Idle actors

When an actor goes to sleep, the node tidies its history in the bucket
([ADR 0042](../adr/0042-compacting-an-idle-actors-history.md)). You rarely need
these.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_idle_snapshots_total` | counter | `outcome` | Snapshots taken as an actor goes to sleep: `created`, `existed`, `failed`, `busy` (8 already under way). `refused` is a bug: report it. |
| `wasmkeep_idle_compactions_total` | counter | `outcome` | Tidying passes. `done`; `continued`: another pass follows; `stopped`: the rest waits for the actor's next write; `changed`, `nothing`, `refused`, `busy`: no work done. |
| `wasmkeep_idle_sweep_total` | counter | `outcome` | Search for passes that were lost: `queued`, `held`, `compact` (nothing to do), `young`, `skipped`, `full` (queue full), `failed` (bucket errors). |
| `wasmkeep_idle_passes_dropped_total` | counter | none | Passes forgotten because more than 100,000 actors of an app waited. They keep some old history. |
| `wasmkeep_expiry_passes_total` | counter | none | Passes of [idle expiry](../operate/cluster-operations.md#idle-expiry). Only one node of the app runs them. |
| `wasmkeep_expiry_due` | gauge | none | Actors past their limit that the last pass saw. Above 1,000 for long: expiry does not keep up. |
| `wasmkeep_expiry_candidates_total` | counter | none | Idle actors that the passes acted on. |
| `wasmkeep_expiry_kept_total` | counter | `reason` | Idle actors not deleted. `changed`, `active`, `socket`, `alarm`: in use. `sharded_map`, `aggregation_tree`, `large_room`, `directory`: the limit does not apply. `limit`: a deploy changed it. `deleted`: already gone. `failed`: tried again. |
| `wasmkeep_records_removed_total` | counter | `by` (`pass`, `expiry`, `finisher`) | Records of deleted actors removed from the bucket, a day after they ended by default. |

### Encryption

For an app that is [encrypted in the bucket](../deploy/encrypting-an-app.md).

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_state_keys_denied` | gauge | app | 1 while this node may not read whether the app is encrypted. Give its credentials GET and LIST on `formats/TENANT/APP/state-keys/`. An encrypted app is refused until then. |
| `wasmkeep_sealed_writes_refused_total` | counter | app | Writes not sent because this node may not write the encrypted app. **A batched class loses writes that were not confirmed.** Any rise: run `wasmkeep cluster status`, which names the missing key. |
| `wasmkeep_resealing` | gauge | app | 1 while this node encrypts the app's old history. |
| `wasmkeep_reseal_actors` | gauge | app, `state` (`waiting`, `collecting`, `stuck`) | Actors still to do. `collecting`: their old objects wait for the retention window. `stuck`: the log says why. |
| `wasmkeep_resealed_actors_total` | counter | app, `outcome` (`written`, `collecting`, `clean`, `removed`, `elsewhere`, `busy`, `stuck`, `failed`) | Actors looked at for this. |

## Copies on the local disk

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_local_reclaimed_total` | counter | `reason` (`removed`, `unused`) | Databases that the node deleted from its own disk: the actor is gone, or [nobody used the copy](../operate/cluster.md#unused-local-copies) and the bucket has the same data. |
| `wasmkeep_local_reclaimed_bytes_total` | counter | `reason` (same) | Bytes freed that way. |
| `wasmkeep_local_copies` | gauge | app | Older databases that a restore [set aside](../operate/cluster.md#copies-a-restore-set-aside), counted every hour. They stay until the actor is deleted. |
| `wasmkeep_local_copies_bytes` | gauge | app | Bytes they take. |

### Local copies not in use

An actor that moves away or sleeps can leave its database on this disk. The
node counts such files by walking its data directory, slowly: about an hour for
100,000 actors.

**Do not use these numbers to decide which files to delete.** The node does not
check here whether the bucket has the same data. It
[removes copies by itself](../operate/cluster.md#unused-local-copies) when it can
prove that. So a value well above zero can be normal.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_local_copies_not_in_use` | gauge | app | Copies found by the last complete walk. Absent before the first. |
| `wasmkeep_local_copies_not_in_use_bytes` | gauge | app | Bytes they take. |
| `wasmkeep_local_copies_not_in_use_oldest_seconds` | gauge | app | Time since the oldest was last changed. |
| `wasmkeep_local_copy_scan_timestamp_seconds` | gauge | app | When the last complete walk ended, as Unix time. |
| `wasmkeep_local_copy_scan_entries_total` | counter | app | Directory entries visited. |
| `wasmkeep_local_copy_scan_stats_total` | counter | app | File lookups made. |
| `wasmkeep_local_copy_scan_errors_total` | counter | app | Walks given up on a read error. The last good result stays. |

## Batched writes

These cover classes with `batched` writes, and their uploads in all modes.
[What each mode means](../build/what-saved-means.md).

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_unsent_age_seconds` | histogram | none | Age of the oldest unsent write at each capture. Past `--max-unsent-age`, the next event waits. |
| `wasmkeep_batched_waits_total` | counter | `reason` | Times the next event had to wait: `age` (a write waited too long), `bytes` (the segment was full), `budget` (the node had too much in flight). |
| `wasmkeep_event_start_rule_wait_seconds` | histogram | app, `class` | How long the next event was held back. |
| `wasmkeep_flush_seconds` | histogram | none | How long a flush took. |
| `wasmkeep_plain_events_dropped_total` | counter | `reason` | **Events whose writes the bucket had not confirmed when the node gave the actor up: they can be lost.** `stop`: a stop ran out of time. `failure`: an upload failed. `lapse`, `lost_lease`: the node lost its lease. `panic`, `app_deleted`. `unbarriered` is a bug: report it. |
| `wasmkeep_segment_upload_seconds` | histogram | none | One upload of writes, retries included, for strict classes too. Slow uploads: the bucket. Fast uploads but long waits: the node. |
| `wasmkeep_segment_upload_retries_total` | counter | none | Uploads sent again. Rising: the bucket or the link is unreliable. |
| `wasmkeep_segment_upload_failures_total` | counter | none | Uploads given up. The event fails, or the actor is given up. |
| `wasmkeep_segment_events` | histogram | none | Events in each batched segment. |
| `wasmkeep_segment_bytes` | histogram | none | Size of each batched segment. |
| `wasmkeep_upload_budget_bytes_in_use` | gauge | none | Bytes in flight, of 256 MiB for the node. |
| `wasmkeep_budget_share_part` | gauge | `budget` (`uploads`, `witness`, `restore_reads`, `restore_megabytes`), app | Each app's equal part of a budget that the apps share. Half of it is never lent to another app. |
| `wasmkeep_budget_share_in_use` | gauge | `budget`, app | What the app uses of it now. |

### Gated writes

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_gated_answers` | gauge | none | Answers held until the bucket has their writes. Only growing: the bucket is slower than the callers. |
| `wasmkeep_gated_answer_bytes` | gauge | none | Bytes of those answers, until the caller's side has taken them. Never above 64 MiB. |
| `wasmkeep_gated_room_bytes` | gauge | none | Room taken for answers, of 64 MiB for the node: the bytes held, and a small place for each request that runs. Near 64 MiB: the next requests wait. |
| `wasmkeep_gated_room_waits_total` | counter | `at` (`start`, `head`, `words`) | Waits for that room. `start`: a request before it ran. `head`: an answer with large headers. `words`: the text of an error. Rising: the bucket or the callers are too slow. |
| `wasmkeep_gated_room_wait_seconds` | histogram | none | How long those waits took. |
| `wasmkeep_gated_bodies_cut_total` | counter | `reason` (`reader`, `delete`, `transaction`) | Answers whose body was cut. `reader`: the caller did not take what was ready within 30 s. `delete`, `transaction`: no room for a body behind `delete-self` or an open transaction. Change the app: answer before, or commit before. |
| `wasmkeep_gated_answer_wait_seconds` | histogram | none | How long an answer was held: about one upload, or two. |
| `wasmkeep_gated_answers_unknown_total` | counter | `reason` (`hold_ended`, `upload_failed`, `lease_lost`, `capture_restarted`) | Answers replaced by "unknown" (503 with `x-wasmkeep-outcome: unknown`). **The write may or may not be kept.** The caller decides whether to send it again. |

## Witnesses

For `peer-held` classes: a second node, the witness, holds a write until the
bucket has it ([how it works](../protocols/witnesses.md)).

**On the node that runs the actor:**

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_witness_tenures` | gauge | app, `class`, `level`, `reason` | Actors in memory, by `level`: `peer` (confirmed by a witness) or `strict` (confirmed by the bucket). `reason`, for strict: `unnamed` (no witness yet), `tail` (just taken over), `refused`, `ended` (the witness failed), `spent` (no more change until its next start). |
| `wasmkeep_witness_call_seconds` | histogram | `call` (`append`, `landed`, `seal`) | Round trip of a call to a witness. Calls without an answer are not in it. |
| `wasmkeep_witness_backlog_bytes` | gauge | none | The largest amount that one actor has on a witness and not yet in the bucket. Above 4 MiB, writes wait for the bucket. |
| `wasmkeep_witness_backlog_age_seconds` | gauge | none | Age of the oldest such write. Above 2 s, writes wait for the bucket. |
| `wasmkeep_witness_backlog_waits_total` | counter | none | Writes that waited for the bucket at those limits: a busy actor or a slow bucket. |
| `wasmkeep_witness_resumes_total` | counter | none | Witnesses that came back and were used again. |
| `wasmkeep_witness_rewrites_total` | counter | `why`, `to` (`witness`, `none`), `outcome` (`written`, `conflict`, `unresolved`) | Changes of an actor's witness. `why`: `tail`, `unnamed`, `gone` (its disk was replaced), `leaving` (it drains), `silent` (no answer for two minutes). |
| `wasmkeep_witness_acquired_not_set_below_total` | counter | none | Should stay at 0. Above: report a bug. |
| `wasmkeep_owner_tails_total` | counter | `outcome` (`kept`, `no_room`, `expired`) | Copies kept in memory of confirmed writes that only the witness had, when this node gave the actor up. `kept` rising: uploads to the bucket fail. |
| `wasmkeep_owner_tails_bytes` | gauge | none | Bytes of those copies. At most 64 MiB. |

A few minutes after a rolling restart, this share should be near 0:

```promql
sum(wasmkeep_witness_tenures{level="strict"}) / sum(wasmkeep_witness_tenures)
```

**On a node that takes an actor over:**

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_witness_takeover_waits_total` | counter | `reason` | Takeovers that wait for writes on the witness: `no_answer`, `other_store` (its disk was replaced), `refused`, `bucket`, `not_a_chain`. The actor answers 503 meanwhile. [What to do](../operate/cluster-operations.md#an-actor-that-waits-for-its-witness). |
| `wasmkeep_witness_tails_total` | counter | `outcome` (`uploaded`, `covered`, `kept`) | Takeovers that got those writes: from the witness, already in the bucket, or from this node's own copy. |
| `wasmkeep_witness_tails_started_total` | counter | none | Such fetches begun. One without an `uploaded` after it was cut. |
| `wasmkeep_witness_tail_segments_total` | counter | none | Segments uploaded that way. |

**On the witness:**

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_witness_owed_oldest_seconds` | gauge | none | How long the oldest confirmed writes, held here alone, have failed to reach the bucket. **Above 600: keep this node's data directory**, and read its log. |
| `wasmkeep_witness_owed_total` | counter | `outcome` (`home`, `failed`) | Tries to bring such writes to the bucket after their owner is gone. Some `failed` before `home` are normal. |
| `wasmkeep_witness_older_stores` | gauge | none | Above 0: the node was started from an older copy of its disk. [What to do](../operate/cluster-operations.md#a-witness-with-an-older-disk). |
| `wasmkeep_witness_reserve_missing` | gauge | none | 1 while the disk is too full to hold new writes for others. After an hour: make room, and **delete no actor or witness files**. |
| `wasmkeep_witness_bytes` | gauge | none | Bytes held for other nodes. |
| `wasmkeep_witness_orphan_bytes` | gauge | none | Those of apps no longer served here. Nothing removes them. |
| `wasmkeep_witness_calls_total` | counter | `call`, `answer` (`held`, `ok`, `no_room`, `behind`, `failed`, `refused`) | Calls answered. `failed`: the disk. `refused`: an old or invalid call, or this node drains. |
| `wasmkeep_witness_no_room_total` | counter | none | Writes not taken for lack of room, or while the process stops. |
| `wasmkeep_witness_errors_total` | counter | none | Failed operations of the store. |
| `wasmkeep_witness_fsync_seconds` | histogram | none | Time spent in fsync for one call: the disk's part of the round trip. |
| `wasmkeep_witness_sweeps_total` | counter | `outcome` | Cleanup of writes nobody asked about for an hour. Dropped: `dropped`, `over`, `loss_accepted`, `removed`. Kept: `not_in_bucket`, `unnamed`, `failed`. |
| `wasmkeep_witness_swept_bytes_total` | counter | none | Bytes dropped by it. |
| `wasmkeep_witness_name_list_pages_total` | counter | none | Bucket listings made by it. |

Steady `not_in_bucket` while `wasmkeep_witness_bytes` does not fall: this disk
may hold the only copy of confirmed writes. A takeover of the actor saves them.
`wasmkeep actor accept-loss` gives them up for good.

## Front and static assets

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_front_requests_total` | counter | app, `outcome` | Requests to the front, counted when they end. Outcomes below. |
| `wasmkeep_front_request_seconds` | histogram | app | Time to the last byte of the answer. |
| `wasmkeep_front_cpu_seconds` | histogram | app | Guest CPU of each request, against `--front-cpu-budget-ms`. |
| `wasmkeep_front_fuel` | histogram | app | Guest work of each request, in [fuel](#fuel). |
| `wasmkeep_front_slots_in_use` | gauge | none | Front requests running now, of `--max-front-requests`. |
| `wasmkeep_front_calls_total` | counter | app, `outcome` | Calls from the front to actors. `ok`: the actor answered. `busy`: a quarter of the slots already wait for that actor. `timeout`. `failed`: any other error. |
| `wasmkeep_asset_requests_total` | counter | app, `outcome` (`ok`, `not_modified`, `partial`, `redirect`, `spa`, `not_found`, `to_front`, `unavailable`) | Requests for static files. |
| `wasmkeep_asset_bytes_total` | counter | app, `encoding` (`identity`, `br`, `gzip`) | Bytes of static files served. |
| `wasmkeep_asset_fetches_total` | counter | app, `outcome` (`ok`, `digest_mismatch`, `unavailable`) | Static files read from the bucket. `digest_mismatch`: the file in the bucket is damaged. Deploy again. |
| `wasmkeep_asset_cache_bytes` | gauge | app | Static files kept on disk. All apps share `--assets-cache-bytes`. |

**Outcomes of `wasmkeep_front_requests_total`:**

| `outcome` | Meaning |
|---|---|
| `ok` | The front answered. |
| `handoff` | It handed a WebSocket to an actor. |
| `busy` | 503: no free slot. Raise `--max-front-requests`, or find what the front waits for. |
| `unconfigured` | 503: a required value is missing, or the secrets cannot be opened. The log has the names. |
| `cpu_budget`, `wall`, `trap`, `no_response` | 500: too much CPU, over 30 s, a crash, or no valid answer. If the answer had begun, the client already got its status. |
| `client_gone` | The client left first. |

Failures are also logged, up to 10 lines for each reason in a minute.

## Connections to databases and brokers

`binding` is the name of the [connection](../connect/connections.md) in your
project, or `_undeclared`.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_connect_calls_total` | counter | app, `binding`, `kind`, `outcome` | Calls. `ok`; `error`: the server said no; `not_allowed`; `unavailable`: nothing was sent; `timeout`; `too_large`; `unknown_outcome`: **it may have run**. |
| `wasmkeep_connect_call_seconds` | histogram | app, `binding`, `kind` | Time of a call, waiting for a connection included. |
| `wasmkeep_connect_errors_total` | counter | app, `binding`, `kind`, `error` (`not_allowed`, `unavailable`, `timeout`, `unknown_outcome`, `too_large`, `sql`, `server`, `no_responders`, `jetstream`, `bucket`, `conflict`) | Calls that failed, by kind of error. |
| `wasmkeep_connect_pool_connections` | gauge | app, `binding`, `state` (`idle`, `in_use`, `closing`) | Connections on this node. At most `pool`, or twice that while a URL changes. |
| `wasmkeep_connect_pool_wait_seconds` | histogram | app, `binding` | Time spent waiting for a connection. |
| `wasmkeep_connect_connects_total` | counter | app, `binding`, `outcome` (`ok`, `refused`, `tls`, `auth`, `failed`) | Connections opened or not. `refused`: the address is not in `--allow-connection`. |
| `wasmkeep_connect_failovers_total` | counter | app, `binding`, `change` | Changes of server: `primary`, `server`, `topology` (Redis cluster), `moved` (a Redis slot). Rising outside planned work: the database is not stable. |
| `wasmkeep_connect_breaker_state` | gauge | app, `binding` | 0 closed. 1 open: calls fail at once, for 1 to 5 s, after 5 failures in a row to reach the server. 2: one call is let through. |
| `wasmkeep_connect_breaker_trips_total` | counter | app, `binding` | Times it opened. Rising: the server does not answer this node. |

Transactions that last across calls:

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_connect_lent_connections` | gauge | app, `binding` | Connections held by open PostgreSQL transactions: at most `pool - 1`, or the only one of a pool of 1. |
| `wasmkeep_connect_begin_wait_seconds` | histogram | app, `binding` | How long `begin` waited for its connection. |
| `wasmkeep_connect_rollbacks_total` | counter | app, `binding`, `reason` | Rollbacks. `rollback`: your code asked. `timeout`, `event_end`, `dropped`: your code left it open. `commit_refused`: the server said no. `broken`: a call failed. `closed`: the connections were closed. |
| `wasmkeep_connect_rollback_seconds` | histogram | app, `binding` | How long a rollback took. Near 1 s: too slow, so the connection was closed. |

A limit for the whole cluster
([`pool-total`](../connect/connections.md#a-limit-for-the-whole-cluster-pool-total)):

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_connect_pool_total` | gauge | app, `binding` | The limit in the version that this node runs. |
| `wasmkeep_connect_pool_claim` | gauge | app, `binding`, `state` (`confirmed`, `asked`, `part`) | This node's share: what it may open, what it asks for, and an equal split. `part` above `confirmed` for over half a minute: its raise is refused. |
| `wasmkeep_connect_pool_claims_sum` | gauge | app, `binding` | The sum of all nodes' shares. Compare it with the limit. |
| `wasmkeep_connect_pool_raises_total` | counter | app, `binding`, `outcome` (`confirmed`, `refused`, `unknown`) | Tries to raise the share. `unknown`: a live node shows no share. |
| `wasmkeep_connect_no_share_total` | counter | app, `binding` | Calls that got `unavailable("no pool share")`. Steady on one node: the limit is too low for the number of nodes. |

## Files

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_blob_ops_total` | counter | app, `op` (`head`, `get`, `put`, `read`, `write`, `delete`, `list`), `outcome` (`ok`, `not_found`, `conflict`, `too_large`, `quota`, `not_allowed`, `unavailable`) | File calls. |
| `wasmkeep_blob_unanswered_total` | counter | app, `op` (`delete`, `write`) | Requests that got no answer. **They may still take effect, even after a later write** ([files](../build/files.md#writing-over-a-file)). |
| `wasmkeep_blob_bytes_total` | counter | app, `direction` (`in`, `out`) | Bytes written and read through the node. |
| `wasmkeep_blob_stored_bytes` | gauge | app | Bytes stored, counted every hour. Over `--max-app-blob-bytes`, writes are refused. |
| `wasmkeep_blob_stored_files` | gauge | app | Files stored, counted every hour. |
| `wasmkeep_blob_links_total` | counter | app, `kind` (`download`, `upload`) | Links made. |
| `wasmkeep_blob_links_mode` | gauge | none | 1 when downloads go straight to the bucket, 0 when they go through a node. |
| `wasmkeep_blob_downloads_open` | gauge | none | Downloads through this node now. At `--max-open-downloads`, the next gets a 503. |
| `wasmkeep_blob_node_link_requests_total` | counter | app, `outcome` | Requests to such links. `ok`, `expired`, `bad_token`, `wrong_app`; `exists`: a file is there; `wrong_size`: another size or type; `busy`: the upload is already running; `slow`; `full`: too many downloads. |
| `wasmkeep_blob_sweeps_total` | counter | app, `outcome` | Cleanup of deleted actors' files. `swept`, `final`, `old_epoch`: done. `not_deleted`: the actor exists, so its files stay. `aged_out`, `failed`: kept and tried again. |
| `wasmkeep_blob_sealed_again_total` | counter | app, `outcome` (`sealed`, `changed`, `stuck`, `failed`) | Plain files encrypted later. Only `stuck` needs you: the log says why. |
