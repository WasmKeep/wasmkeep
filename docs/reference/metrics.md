# Metrics reference

Every series a node serves on its metrics page, with its type, labels and meaning. For what to
alert on and how to read the page, see [Monitoring](../monitoring.md); this page is the
catalogue behind it. For what to do when a status code or a readiness reason shows up, see
[Troubleshooting](../troubleshooting.md).

The list follows `crates/wasmkeep-server/src/metrics.rs` and `metrics/render.rs`. A script,
`scripts/check-metrics-reference.py`, fails when a metric name is in the code and not on this page,
or the other way round. It checks names only; types, labels and meanings are kept by hand.

## Reading the tables

- **Type** is the Prometheus type. A histogram `x` is served as `x_bucket`, `x_sum` and `x_count`.
- **app** in the Labels column stands for the two labels `tenant` and `app` of the app the series
  is about. A node that serves several apps ([ADR 0038](../adr/0038-several-apps-per-process.md))
  has one series per app.
- A family whose label values are a fixed set is on the page at 0 from the first scrape, so
  `increase()` sees the first event. Families keyed by class or app appear at their first event.
- Counters count from the start of the process; use `rate()` or `increase()`.

## Live app usage

These counters start at zero for each configured app. A process restart resets them.
See [Monitoring](../monitoring.md#live-app-usage) for the counting points and exclusions.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_app_requests_total` | counter | app | Outside HTTP requests and upgrade attempts at the node that accepted the client connection. A forward adds nothing at the owner. |
| `wasmkeep_app_guest_seconds_total` | counter | app, `kind` (`actor`, `front`) | Seconds charged for completed guest segments, including instantiation. Host calls and waits are excluded. Short stretches use elapsed time. Longer work switches to thread CPU time on Linux and macOS. |
| `wasmkeep_app_sql_seconds_total` | counter | app | Guest SQLite statement time, including failed statements. Thread CPU seconds on Linux and macOS. Elapsed seconds elsewhere. |
| `wasmkeep_app_requests_per_second` | gauge | app | Request tokens that the operator's limit gives the app each second on this node. Absent without a limit. |
| `wasmkeep_app_request_burst` | gauge | app | The most request tokens it can save up. |
| `wasmkeep_app_limit_refusals_total` | counter | app, `reason` (`request_rate`) | Requests, upgrades and subscriptions that the limit refused. |
| `wasmkeep_app_actor_cpu_budget_seconds` | gauge | app | Guest CPU for each actor event. |
| `wasmkeep_app_sql_cpu_budget_seconds` | gauge | app | SQLite CPU for each actor event. |
| `wasmkeep_app_sql_slots` | gauge | app | The most guest SQLite calls at once. Absent without a limit, as are the next four. |
| `wasmkeep_app_sql_slots_in_use` | gauge | app | Slots held now, including work that waits for a worker or the replica lock. |
| `wasmkeep_app_sql_waits_total` | counter | app | Calls that had to wait for a slot. |
| `wasmkeep_app_sql_wait_seconds_total` | counter | app | Time waited, counted when each wait ends, a cancelled one too. |
| `wasmkeep_app_sql_wait_timeouts_total` | counter | app | Waits that reached the event's deadline. |
| `wasmkeep_app_resident_actor_seconds_total` | counter | app | Seconds with a registered mailbox, summed over actors. Includes actors still resident at scrape time. |
| `wasmkeep_app_bucket_requests_total` | counter | app, `operation` (`get`, `head`, `put`, `delete`, `list`, `copy`, `rename`, `multipart`) | Store calls by key. Each deleted key counts once. Keys outside the app roots use `tenant=""`, `app="unattributed"`. |
| `wasmkeep_app_bytes_total` | counter | app, `peer` (`client`, `service`, `connector`, `bucket`), `direction` (`sent`, `received`) | Bytes from the node's point of view. Counts HTTP bodies, WebSocket message payloads, connector socket bytes and bucket object data. Bucket bytes use the same ownership rule as bucket calls. |

## Node

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_info` | gauge | `version`, app, `node` (in a cluster) | Always 1: the running version and the node's identity, for joining with other series. |
| `wasmkeep_app_up` | gauge | app | 1 for each app of the process that runs, 0 for one that does not: its start failed or is under way, or the app was deleted. Every app of the node file is there from the first scrape. The log says why. |
| `wasmkeep_app_start_failures_total` | counter | app | Starts of the app that failed. Each is tried again, 1 s later at first, then at most a minute apart. |
| `wasmkeep_ready` | gauge | none | 1 when `/_wasmkeep/ready` answers 200. In a process of several apps, 1 unless an app that runs is not ready: see `wasmkeep_app_up` for one that does not run. |
| `wasmkeep_not_ready` | gauge | `reason` | One series per reason a node can be not ready: 1 for the reason it is not ready, 0 for the others. See [Troubleshooting](../troubleshooting.md#node-not-ready). |
| `wasmkeep_actors_resident` | gauge | none | Actors resident in memory. |
| `wasmkeep_restored_actors_waiting` | gauge | none | Actors restored by `wasmkeep actor restore` that answer 503 on this node, for about 31 s, until no call they sent before can still start. |
| `wasmkeep_classes` | gauge | none | Actor classes served. |
| `wasmkeep_websockets_open` | gauge | none | Open WebSockets. |
| `wasmkeep_runtime_schedule_lag_seconds` | histogram | none | How much later than asked a task sleeping 100 ms woke: the async runtime's scheduling delay. |
| `wasmkeep_allocator_trims_total` | counter | `released` | Actual `malloc_trim` calls, by whether they released memory. |
| `wasmkeep_allocator_trim_seconds` | histogram | none | Time inside `malloc_trim`. |
| `wasmkeep_cpu_budget_exceeded_total` | counter | none | Guest calls stopped for using their CPU budget. |
| `wasmkeep_log_lines_dropped_total` | counter | none | Lines that did not fit in the server's log queue or could not be written to stderr. |
| `wasmkeep_guest_log_lines_total` | counter | none | Lines guests printed that reached the node's log. |
| `wasmkeep_guest_log_dropped_total` | counter | none | Lines guests printed that were dropped over the line rate. |

## Traces

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_trace_spans_dropped_total` | counter | none | Completed spans dropped when the bounded export queue cannot accept them. |
| `wasmkeep_trace_exports_total` | counter | `outcome` (`ok`, `error`) | Export batches that succeeded or failed, including timeouts. |

## Sockets and admission

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_socket_sessions` | gauge | none | Process socket sessions, including relays and upgrades still opening. |
| `wasmkeep_socket_limit_requested` | gauge | none | Requested process socket sessions. |
| `wasmkeep_socket_limit_effective` | gauge | none | Process socket sessions after descriptor budgeting. |
| `wasmkeep_socket_actor_limit_requested` | gauge | none | Requested sockets per actor. |
| `wasmkeep_socket_actor_limit_effective` | gauge | none | Sockets per actor, bounded by the app and process ceilings. |
| `wasmkeep_socket_queued_bytes` | gauge | none | Bytes the process's sockets hold queued toward their clients. |
| `wasmkeep_socket_queued_bytes_limit` | gauge | none | The process's ceiling on those bytes (`--max-queued-bytes-per-node`). |
| `wasmkeep_socket_queue_refused_total` | counter | `scope` (`socket`, `client`, `app`, `process`, `channel`) | Messages an actor's `send` was refused with backpressure because a queued-byte ceiling was reached (`client`: one client address's share; `channel`: a channel socket's allowance). |
| `wasmkeep_channel_sockets` | gauge | none | Channel sockets open now (ADR 0050). |
| `wasmkeep_channels` | gauge | `leg` (`local`, `relayed`) | Channels open now: to an actor on this node, or relayed to its owner. |
| `wasmkeep_channel_handshakes_total` | counter | `outcome` (`accepted`, `refused`, `off`, `draining`) | Handshakes offering channels: accepted by the front, refused by it, offered to a node with channels off, refused by a draining node. |
| `wasmkeep_channel_subscribes_total` | counter | `outcome` (`open`, `refused`, `path`, `duplicate`, `rate`, `capacity`, `unavailable`, `cancelled`) | Channel subscribes, by how they ended. |
| `wasmkeep_channel_closes_total` | counter | `reason` (`client`, `actor`, `moved`, `stalled`, `credit`, `slow`, `budget`, `socket`) | Open channels closed (`budget`: a relayed channel's buffer met a shared queued-byte ceiling). |
| `wasmkeep_channel_socket_closes_total` | counter | `reason` (`protocol`, `control`, `idle`, `going`, `transport`) | Channel sockets closed. |
| `wasmkeep_admission_refused_total` | counter | `reason` (`access`, `capacity`, `overloaded`, `unavailable`, `wrong_app`, `moving`) | Requests, WebSocket upgrades and actor calls refused before their event ran; under `unavailable`, also the actor calls whose callee's event ran and ended with no answer (see `wasmkeep_admission_unavailable_total`). |
| `wasmkeep_admission_unavailable_total` | counter | `cause` (`unconfigured`, `existence`, `ownership`, `refused`, `deploy`, `activation`, `restored`, `late`, `cut`, `trapped`, `no_response`, `panicked`, `stopping`, `interrupted`, `init`) | Requests and actor calls this node could not run now ("this node cannot run the actor now", 503), by why: a required value not set, an existence check without an answer, ownership not settled now (the bucket, this node's lease, a record being removed, a cooldown), the app's actors refused on this node (its secrets, a deleted app, an ownership format), a newer deploy than the node's, an activation cut, an actor restored a moment ago that waits before it runs again (`restored`), another node's call that was sent more than 30 s ago, or a call by an actor this node lost meanwhile (`late`). Actor calls also count here when the callee's event ran and ended with no answer: `cut` (its wall clock, a lease lapse, a failed batched upload or a stop's deadline cut it), `trapped` (the guest trapped, or the host failed the event), `no_response` (the guest returned without setting a response), `panicked` (the event panicked) and `interrupted` (the event was dropped with its actor while the node stopped). These events may have partly run. The caller then gets `callee unavailable: ` followed by why. They also count when the call did not run: `stopping` (the node is stopping) or `init` (the callee's state could not be created). Each is also counted in `wasmkeep_admission_refused_total{reason="unavailable"}`, and logged at WARN with the actor and why, the first of each cause in a minute. |
| `wasmkeep_rate_limit_requests_total` | counter | `outcome` (`admitted`, `quota`, `capacity`, `invalid_key`) | Ingress admission decisions. |
| `wasmkeep_rate_limit_active_keys` | gauge | none | Ingress client buckets retained on this process. |

## Events and actors

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_events_total` | counter | app, `class`, `kind`, `outcome` | Events run. |
| `wasmkeep_event_duration_seconds` | histogram | app, `class`, `kind` (`fetch`, `alarm`, `websocket`, `other`) | How long guest events ran. |
| `wasmkeep_event_fuel` | histogram | app, `class`, `kind` (`fetch`, `alarm`, `websocket`, `other`) | Wasmtime fuel units consumed per guest event; excludes host work. |
| `wasmkeep_event_cuts_total` | counter | `reason` (`wall`, `lease`, `replica`, `stop`) | Events stopped by the host. |
| `wasmkeep_instantiate_seconds` | histogram | none | Instantiating an actor's component. |
| `wasmkeep_wakes_total` | counter | none | Actors brought into memory (created or woken). |
| `wasmkeep_hibernations_total` | counter | none | Actors that left memory (idle, evicted, deleted or shut down). |
| `wasmkeep_requests_abandoned_total` | counter | none | Requests and actor calls not run because their sender had gone while they waited in the actor's queue. |
| `wasmkeep_mailbox_wait_seconds` | histogram | app, `class` | Time from an accepted enqueue to the start of the mailbox job. |
| `wasmkeep_mailbox_host_work_seconds` | histogram | app, `class`, `work` | Exclusive mailbox host work time. |
| `wasmkeep_durable_write_seconds` | histogram | none | `exec-durable`, from the call until it returns: the write is durable then. In a `gated` class that is the commit on this node; the wait for the bucket is in `wasmkeep_gated_answer_wait_seconds`. |
| `wasmkeep_alarm_deliveries_total` | counter | app, `class`, `outcome` (`ran`, `stale`, `duplicate`, `deferred`) | Alarm deliveries run in actor mailboxes. |
| `wasmkeep_alarm_stale_hints_total` | counter | app, `class` | Stale alarm hint clear attempts. |
| `wasmkeep_alarm_admission_retries_total` | counter | none | Alarm deliveries rescheduled after a mailbox admission refusal. |
| `wasmkeep_alarm_dropped_deliveries_total` | counter | none | Alarm deliveries the mailbox dropped before they answered, rescheduled with backoff. |
| `wasmkeep_actor_deletes_total` | counter | `how` (`self`, `self_durable`, `operator`, `expired`) | Actor deletes recorded. |
| `wasmkeep_actor_delete_failures_total` | counter | `how` (same values) | Actor deletes that failed to be recorded (the data stays). |
| `wasmkeep_expiry_passes_total` | counter | none | Idle-expiry passes this node ran as the collecting node. |
| `wasmkeep_expiry_candidates_total` | counter | none | Idle actors the expiry passes found and acted on. |
| `wasmkeep_expiry_due` | gauge | none | Ownership records past their class's idle limit, with no alarm entry in the part of the index read and none armed on this node, in the windows the last idle-expiry pass of this node listed (at most ten pages of each class, from where the pass before stopped); 0 while the node does not collect. |
| `wasmkeep_expiry_kept_total` | counter | `reason` (`changed`, `alarm`, `sharded_map`, `aggregation_tree`, `large_room`, `directory`, `socket`, `active`, `limit`, `deleted`, `failed`) | Idle-expiry candidates kept. |
| `wasmkeep_records_removed_total` | counter | `by` (`pass`, `expiry`, `finisher`) | Ownership records of ended actors removed with their last history (ADR 0054). |
| `wasmkeep_local_reclaimed_total` | counter | `reason` | Copies reclaimed for a removed actor (`removed`) or after the keep time (`unused`). |
| `wasmkeep_local_reclaimed_bytes_total` | counter | `reason` | Bytes reclaimed for the same two reasons. |
| `wasmkeep_local_copies` | gauge | app | Older databases of the app's actors that restores set aside on this node's disk, counted at the start and every hour (ADR 0054, amendment 33). |
| `wasmkeep_local_copies_bytes` | gauge | app | Bytes those copies take. |
| `wasmkeep_local_copies_not_in_use` | gauge | app | [Local copies not in use](../monitoring.md#local-copies-not-in-use) on this node at the last complete walk. Absent until a first walk has ended. |
| `wasmkeep_local_copies_not_in_use_bytes` | gauge | app | Bytes of those copies. |
| `wasmkeep_local_copies_not_in_use_oldest_seconds` | gauge | app | Seconds since the oldest database among them was last modified, at the end of that walk; 0 with none. |
| `wasmkeep_local_copy_scan_timestamp_seconds` | gauge | app | Unix time when the last complete walk ended. |
| `wasmkeep_local_copy_scan_entries_total` | counter | app | Directory entries visited, repeat visits included. |
| `wasmkeep_local_copy_scan_stats_total` | counter | app | File metadata lookups, those of absent files included. |
| `wasmkeep_local_copy_scan_errors_total` | counter | app | Walks given up because a directory or a file's metadata could not be read. |

## Cluster, leases and failover

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_forwards_total` | counter | `kind` (`request`, `websocket`, `call`) | Requests and calls sent to the node that owns the actor. |
| `wasmkeep_failover_waits_total` | counter | `kind` (`request`, `websocket`), `outcome` | Requests kept for an actor whose node was dead or stopping, instead of a 503 at once, by how the wait ended. |
| `wasmkeep_slow_routes_cut_total` | counter | none | Requests, calls, sockets and alarms that no longer waited for a slow read of an ownership record because 512 on the node, or 64 for the same actor, already did. |
| `wasmkeep_failovers_total` | counter | none | Actor leases taken from another node whose lease expired without being released. |
| `wasmkeep_node_lease_writes_total` | counter | none | Node lease (heartbeat) writes that reached the bucket. |
| `wasmkeep_node_lease_failures_total` | counter | none | Node lease writes that failed or timed out. |
| `wasmkeep_node_lease_conflicts_total` | counter | `found` (`landed`, `unchanged`, `older`) | Node lease writes the bucket refused although the lease is still this process's, by what a read then found. |
| `wasmkeep_lease_reads_behind_total` | counter | none | Older or superseded node lease bodies read again. Excludes live reads crossing a fence of the same instance and date. |
| `wasmkeep_node_lease_removals_total` | counter | `outcome` (`removed`, `fenced`, `ended`, `changed`, `unfinished`, `named`, `failed`) | What this node, as its app's remover, did with released, fenced and stale node leases and marks a removal left behind, by outcome. |
| `wasmkeep_lease_reads_stale_total` | counter | none | Ownership judgements refused because every lease read was behind and at least one was older or superseded. Fence crossings alone do not count. |
| `wasmkeep_lease_reads_unpinned_total` | counter | none | Newest node lease bodies replaced by the newest older one read since, after older bodies were read for ttl plus grace with none confirming them. |
| `wasmkeep_node_lease_write_milliseconds` | histogram | none | One node lease write, from its send to its answer. |
| `wasmkeep_node_fences_total` | counter | none | Fences this node wrote over a node that stopped renewing its lease. |
| `wasmkeep_node_hellos_total` | counter | none | Signed hellos from peers that just started, each asking for a listing of the nodes. |
| `wasmkeep_releases_after_lapse_total` | counter | none | Actors this node released after its lease ran out, before it saw the lapse. |
| `wasmkeep_listing_seconds` | histogram | none | One round of reads (or a first listing) of the cluster's heartbeats, once a period for the process, with the view and pins it refreshes. |
| `wasmkeep_heartbeat_read_milliseconds` | histogram | none | One read of a peer's heartbeat; timed-out ones at the read attempt. |
| `wasmkeep_heartbeat_age_milliseconds` | histogram | none | How old each peer's heartbeat was when this process applied it, by its clock; once per read, the process's own node ids left out. |
| `wasmkeep_heartbeat_read_failures_total` | counter | none | Reads of a peer's heartbeat that failed or timed out. |
| `wasmkeep_heartbeat_early_reads_total` | counter | none | Peers' heartbeats read before the next round because the trust in them would have ended before it. |
| `wasmkeep_signatures_refused_full_total` | counter | `record` (`calls`, `control`, `ingress`) | Node calls refused because the record of used signatures was full. |
| `wasmkeep_signatures_public_dropped_total` | counter | none | Signed calls on the public port, refused anyway, not recorded because their record was full. |
| `wasmkeep_signatures_before_start_total` | counter | none | Node calls refused because they were signed before this node started. |
| `wasmkeep_unverified_markers_refused_total` | counter | none | Actor requests and WebSocket upgrades refused with 503 by the take or alarm hand-off marker check, including on standalone nodes. Earlier signature refusals do not reach this check. |
| `wasmkeep_signatures_bad_total` | counter | none | Node calls refused because their signature did not hold (bad, expired or misaddressed). |
| `wasmkeep_websocket_owner_closes_total` | counter | `reason` (`event`, `sweep`, `lease_lapse`, `drain`, `move`) | WebSockets closed with 1012 because this node no longer owned their actor. |
| `wasmkeep_websocket_sweep_reads_total` | counter | none | Ownership records the WebSocket owner sweep read. |
| `wasmkeep_websocket_sweep_unreadable_total` | counter | `read` (`owner`, `parked`) | Ownership records the sweep could not decode and passed over. |
| `wasmkeep_https_connections_total` | counter | `outcome` (`ok`, `failed`, `timed_out`, `address_full`) | Connections to the HTTPS port, by how their handshake ended. |
| `wasmkeep_https_certificate_end_seconds` | gauge | `name` | When a certificate of the HTTPS port ends, in seconds since 1970, by the first name it is for. |
| `wasmkeep_https_certificate_refused` | gauge | `name` | 1 while the files of a certificate of the HTTPS port hold another that is not taken, or while the bucket has one that is not good. |
| `wasmkeep_certificate_orders_total` | counter | `name`, `outcome` (`ordered`, `failed`) | Certificates that this node ordered for the hostname, and attempts that failed. |
| `wasmkeep_certificate_order_failures` | gauge | `name` | Attempts to order the certificate of the hostname that failed in a row, on whatever node; at least 1 while none can be made. 0: all is well. |
| `wasmkeep_write_idle_cuts_total` | counter | none | Connections closed because the client took nothing of a waiting answer for the write-idle limit. |
| `wasmkeep_parked_records` | gauge | none | Ownership records kept for actors that hibernated with sockets open on this node. |
| `wasmkeep_parked_wakes_total` | counter | none | Wakes of an actor whose record was parked on this node. |
| `wasmkeep_parked_releases_total` | counter | `reason` (`last_socket`, `drain`, `move`, `lapse`, `stop`) | Parked ownership records released. |

## Placement

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_placements_total` | counter | app, `kind`, `outcome` | Wake-ups this node sent to another node ([ADR 0041](../adr/0041-placement-at-wake-up.md)). |
| `wasmkeep_placements_received_total` | counter | app, `outcome` | Placed wake-ups received. |
| `wasmkeep_placement_kept_total` | counter | app, `reason` | Placeable wake-ups kept on this node. |
| `wasmkeep_placement_apart_total` | counter | app, `outcome` | Wake-ups of an actor whose companion this node held (apart). |
| `wasmkeep_reseal_actors` | gauge | app, `state` (`waiting`, `collecting`, `stuck`) | Actors whose old history this node is not done with, while an app's old history is sealed again ([ADR 0051](../adr/0051-actor-state-encrypted-in-the-bucket.md)): `waiting` is tried again soon; `collecting` was written, and its old objects wait for the retention window; `stuck` is what the pass cannot do (the log names three). Of the actors that nobody holds, on the app's collecting node only. |
| `wasmkeep_resealed_actors_total` | counter | app, `outcome` (`written`, `collecting`, `clean`, `removed`, `elsewhere`, `busy`, `stuck`, `failed`) | Actors looked at for that, by what came of it. |
| `wasmkeep_ownership_anchors_total` | counter | app, `outcome` (`written`, `failed`) | Ownership records written once more before the actor ran: a hold before this one was lost, and an upload of it may still land ([ADR 0068](../adr/0068-which-history-is-an-actors.md)). After `failed` the event is not run, and the actor is given up. |
| `wasmkeep_unproven_actors` | gauge | app, `state` (`waiting`, `witness`, `stuck`) | Sleeping actors whose ownership record does not say yet what their history is, so that a backup marks them as provisional ([ADR 0068](../adr/0068-which-history-is-an-actors.md)). The app's collecting node goes over them every half hour and has the record say it: `waiting` is still to be looked at or done; `witness` needs writes that a witness has, which the actor's next wake fetches; `stuck` was taken and its restore failed (the log says why), and is tried again a day later. Not counted: an actor with a name so long that its key has only a hash, one without an ownership record, and one whose last holder's lease may still run, which a later round takes. 0 on the other nodes. |
| `wasmkeep_proved_actors_total` | counter | app, `outcome` (`stamped`, `elsewhere`, `later`, `stuck`, `failed`) | Actors taken for that, by what came of it. |
| `wasmkeep_restore_late_objects_total` | counter | app | Uploads that landed after their hold had ended and are not of the history that the actor's ownership record names, left out of its restores, once per restore ([ADR 0068](../adr/0068-which-history-is-an-actors.md)). No acknowledged write is in them. |
| `wasmkeep_restore_left_out_objects_total` | counter | app | Objects that an encrypted app takes no more (in the clear, or under a retired data key), left out of its actors' restores since no acknowledged write can be in them ([ADR 0051](../adr/0051-actor-state-encrypted-in-the-bucket.md)). |
| `wasmkeep_resealing` | gauge | app | 1 while this node seals an app's old history again; 0 on a node with `--no-resealing`, or once it is over. |
| `wasmkeep_sealed_writes_refused_total` | counter | app | Writes not sent because this node refuses the app for its encryption ([ADR 0051](../adr/0051-actor-state-encrypted-in-the-bucket.md)). |
| `wasmkeep_state_keys_denied` | gauge | app | 1 while this node may not read how the app is encrypted in the bucket ([ADR 0051](../adr/0051-actor-state-encrypted-in-the-bucket.md)). |
| `wasmkeep_placement_spread_total` | counter | app, `outcome` | Wake-ups of a big room's edge spread over the live nodes (spread). |
| `wasmkeep_placement_fill` | gauge | app, `kind` (`residents`, `sockets`) | This node id's fill, in thousandths. |
| `wasmkeep_rebalance_misplaced` | gauge | app | Spread actors held here whose home is another node ([ADR 0040, section 14](../adr/0040-directory-broadcast-groups-and-the-reconnecting-room.md#14-edges-spread-over-the-nodes-amended-2026-11-22)). |
| `wasmkeep_rebalance_moves_total` | counter | app, `outcome` (`moved`, `taken_elsewhere`, `busy`, `failed`) | Moves of a spread actor to its home. |
| `wasmkeep_rebalance_sockets_closed_total` | counter | app | Sockets those moves closed with 1012. |
| `wasmkeep_rebalance_paused` | gauge | app, `reason` | 1 for the reason the rebalance is paused. |
| `wasmkeep_load_moves_started_total` | counter | app | Moves of running actors by load started ([ADR 0057](../adr/0057-moving-running-actors-by-load.md)). |
| `wasmkeep_load_moves_total` | counter | app, `outcome` (`moved`, `taken_elsewhere`, `busy`, `failed`) | Moves by load that ended. |
| `wasmkeep_load_moves_kept_total` | counter | app, `reason` (`rate`, `in_flight`, `sockets`, `no_target`, `share`, `rest`, `young`, `event`, `held`, `pool`) | Passes above in which an actor or the node was held back, each reason once per pass. |
| `wasmkeep_load_moves_paused` | gauge | app, `reason` | 1 for the reason moves by load are paused. |
| `wasmkeep_load_moves_above_seconds` | gauge | app | For how long this node has been above its app's fill. |
| `wasmkeep_load_moves_sockets_closed_total` | counter | app | Sockets moves by load closed with 1012. |

## Bucket, restore and history

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_bucket_requests_total` | counter | `operation` (`get`, `head`, `put`, `delete`, `list`, `copy`, `rename`, `multipart`), `status` (`ok`, `not_found`, `precondition`, `error`), `family` (`nodes`, `control`, `formats`, `usage`, `apps`, `assets`, `wal`, `snapshot`, `history`, `owners`, `leases`, `alarms`, `moves`, `deletes`, `restores`, `ended`, `blobs`, `other`) | Requests to the bucket, by what the key holds. |
| `wasmkeep_bucket_request_seconds` | histogram | `operation`, `status` | How long a bucket request took; a listing counts to its end or drop. |
| `wasmkeep_bucket_connections` | gauge | none | HTTP/1 connections believed open across bucket lanes and overflow. |
| `wasmkeep_bucket_slow_connections_closed_total` | counter | none | Idle connections closed for slow answers. |
| `wasmkeep_bucket_first_byte_seconds` | histogram | none | Time from sending an HTTP attempt to receiving its headers. |
| `wasmkeep_restore_read_seconds` | histogram | none | One object a restore read from the bucket, resends included. |
| `wasmkeep_clock_offset_milliseconds` | gauge | `to` (`bucket`, `nodes`) | How far this node's clock is ahead of the bucket's, and of the middle of all nodes'; behind is negative. Absent while not known. |
| `wasmkeep_restore_part_seconds` | histogram | `part` (`tail`, `list`, `read`, `whole`) | The parts of a restore: the tail its witness had, each listing of the history, its objects read and applied, and all of it. |
| `wasmkeep_takeover_seconds` | histogram | `step` (`fenced`, `taken`) | How long after a dead node's actors were free this node had fenced it, and took each of them. |
| `wasmkeep_early_objects_total` | counter | `outcome` (`read`, `used`, `dropped`) | Objects of an actor's history read while its node was suspected dead: each one read, then used by the restore on this node or dropped. |
| `wasmkeep_restore_failures_total` | counter | none | Restores that failed or ran out of time; the next event restores again. |
| `wasmkeep_snapshot_upload_failures_total` | counter | none | Snapshot uploads not acknowledged; a periodic one is tried again. |
| `wasmkeep_idle_snapshots_total` | counter | `outcome` (`created`, `existed`, `failed`, `refused`, `busy`) | Snapshots at the head taken when an actor hibernates. |
| `wasmkeep_idle_compactions_total` | counter | `outcome` (`done`, `continued`, `stopped`, `changed`, `nothing`, `refused`, `busy`) | Idle passes a retention window after an actor's release, and continuations after a deadline or bucket failure under the hold, by outcome. |
| `wasmkeep_idle_sweep_total` | counter | `outcome` (`queued`, `held`, `compact`, `young`, `skipped`, `full`, `failed`) | Ownership records considered by the idle sweep: `queued` adds a first pass; `held` names any holder; `compact` has no keys the unchanged rule can collect (also a read-only wake with no matching snapshot); `young` waits for the age window; `skipped` is excluded, cached by key/ETag, or already queued/armed; `full` stops the round on a full queue; `failed` is a failed or timed-out LIST/GET (including its body), or an unreadable record. Held, compact and unreadable records are cached by key/ETag, up to 200,000 entries; unchanged cached records need no more GET or actor LIST. Pairs no longer listed are evicted, and a wrapping cursor lets uncached records make progress. One app's elected node lists owners every 30 minutes, ±10% jitter, first after 30 minutes. |
| `wasmkeep_idle_passes_dropped_total` | counter | none | Idle passes not remembered because the node's queue was full. |
| `wasmkeep_history_collected_total` | counter | none | Objects of actors' history deleted from the bucket by garbage collection. |
| `wasmkeep_history_collect_failures_total` | counter | none | Garbage-collection passes that failed; the next snapshot tries again. |

## Batched writes

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_batched_waits_total` | counter | `reason` (`age`, `bytes`, `budget`) | Times a batched actor's next event waited at the end of the one before. |
| `wasmkeep_event_start_rule_wait_seconds` | histogram | app, `class` | Batched boundary time gating the next event (capture, budget and upload wait). |
| `wasmkeep_unsent_age_seconds` | histogram | none | The oldest uncaptured commit's age at each batched capture. |
| `wasmkeep_segment_events` | histogram | none | Events per batched segment. |
| `wasmkeep_segment_bytes` | histogram | none | Encoded bytes per batched segment. |
| `wasmkeep_segment_upload_seconds` | histogram | none | A segment's upload, from its first PUT to the acknowledgement; failed uploads are not observed. |
| `wasmkeep_segment_upload_retries_total` | counter | none | PUTs of a segment sent again after an error, a stall or a race. |
| `wasmkeep_segment_upload_failures_total` | counter | none | Segment uploads given up without an acknowledgement. |
| `wasmkeep_flush_seconds` | histogram | none | How long a batched flush took. |
| `wasmkeep_gated_answers` | gauge | none | Answers of gated actors held on this node now, until the bucket has the writes they can speak of. |
| `wasmkeep_gated_answer_bytes` | gauge | none | Bytes of those held answers: heads and the parts of bodies read so far. The bounds are 64 MiB for the node, and 4 MiB and 1,024 answers for one actor. They are looked at when an event ends: past one, the actor's next event waits. What is under way can pass them. |
| `wasmkeep_gated_answer_wait_seconds` | histogram | none | How long an answer of a gated actor waited for the bucket before it was told. Answers that became "unknown" and callers that left are not observed. |
| `wasmkeep_gated_answers_unknown_total` | counter | `reason` (`hold_ended`, `upload_failed`, `lease_lost`, `capture_restarted`) | Answers of gated actors told "unknown" (503 with `x-wasmkeep-outcome: unknown`) in place of what the guest answered, and bodies that broke off, because the bucket did not confirm their writes. |
| `wasmkeep_witness_bytes` | gauge | none | Bytes held for other nodes on this process's witness disks, including orphaned apps. |
| `wasmkeep_witness_orphan_bytes` | gauge | none | Held bytes belonging to apps no longer served here. Counted only; no sweep. |
| `wasmkeep_witness_no_room_total` | counter | none | Appends refused for capacity (the node, the app's share, the tenure or the replay record) or while the witness drains. |
| `wasmkeep_witness_errors_total` | counter | none | Witness store operations that failed, including a wrong store id or a sealed generation. |
| `wasmkeep_witness_backlog_bytes` | gauge | none | The largest backlog of one actor of this node (acknowledged on a witness, not in the bucket yet). |
| `wasmkeep_witness_backlog_age_seconds` | gauge | none | The age of the oldest segment among this node's actors' backlogs. |
| `wasmkeep_witness_backlog_waits_total` | counter | none | Writes a witness held that waited for the bucket at the backlog's bounds. |
| `wasmkeep_witness_rewrites_total` | counter | `why` (`tail`, `unnamed`, `gone`, `leaving`, `silent`), `to` (`witness`, `none`), `outcome` (`written`, `conflict`, `unresolved`) | Second writes of an ownership record by its holder, at its generation, to name another witness or none. |
| `wasmkeep_witness_resumes_total` | counter | none | Levels that came back on the witness their record names, with no record write. |
| `wasmkeep_witness_acquired_not_set_below_total` | counter | none | Acquisitions whose ownership record was not set below its generation, which none should write; each with a `WARN` line. |
| `wasmkeep_witness_takeover_waits_total` | counter | `reason` (`no_answer`, `other_store`, `refused`, `bucket`, `not_a_chain`) | Takeovers that waited for the store of the tail their record carries. |
| `wasmkeep_witness_tails_total` | counter | `outcome` (`covered`, `uploaded`, `kept`) | Tails resolved before a restore. |
| `wasmkeep_witness_tail_segments_total` | counter | none | Segments a takeover uploaded from a witness's store, or from what this node had kept. |
| `wasmkeep_owner_tails_total` | counter | `outcome` (`kept`, `no_room`, `expired`) | Actors given up here with acknowledged writes that only their witness was known to have, by whether this node kept a copy in memory, and copies dropped after an hour. |
| `wasmkeep_owner_tails_bytes` | gauge | none | Bytes of such copies in memory. |
| `wasmkeep_witness_tails_started_total` | counter | none | Takeovers that sealed a tail's store and start uploading what it returned, each with a log line. |
| `wasmkeep_witness_sweeps_total` | counter | `outcome` (`dropped`, `over`, `loss_accepted`, `removed`, `not_in_bucket`, `unnamed`, `failed`) | Tenures held on this node's witness store, quiet for an hour, that its sweep judged: dropped because the bucket returned its segments held (`dropped`), the actor's ownership record shows it over (`over`, or `loss_accepted` after an accepted loss) or was removed (`removed`); kept otherwise. |
| `wasmkeep_witness_owed_total` | counter | `outcome` (`home`, `failed`) | Tries to bring writes into the bucket that only this node's witness store held, their owner gone and nobody calling the actor: the actor was taken over, or not this time. |
| `wasmkeep_witness_owed_oldest_seconds` | gauge | none | How long the oldest such writes are owed since a first try to bring them home failed; 0 without any. |
| `wasmkeep_witness_reserve_missing` | gauge | none | Witness stores without the room that they keep for landings and takeovers on a full disk; they hold no new writes until they have it. |
| `wasmkeep_witness_older_stores` | gauge | none | Witness stores that this node found to be older copies of its disk and set aside, while their folders are in its data directory. Above 0: see [what to do](../cluster-operations.md#a-witness-with-an-older-disk). |
| `wasmkeep_witness_swept_bytes_total` | counter | none | Bytes the witness store's sweep dropped. |
| `wasmkeep_witness_name_list_pages_total` | counter | none | List requests (1,000 keys each) of ownership records by the witness store's sweep, for the actors it holds by a digest of their name. |
| `wasmkeep_witness_tenures` | gauge | app, `class`, `level` (`peer`, `strict`), `reason` on strict (`unnamed`, `tail`, `refused`, `ended`, `spent`) | Resident tenures of `peer-held` classes held here, at the level or strict. Strict classes are not counted. |
| `wasmkeep_witness_calls_total` | counter | `call` (`append`, `landed`, `seal`), `answer` (`held`, `ok`, `no_room`, `behind`, `failed`, `refused`) | Witness calls this node's store answered. |
| `wasmkeep_witness_call_seconds` | histogram | `call` | The round trip of a witness call this node made; calls not answered are not observed. Buckets of 0.5 ms to 5 s, fine around 32 ms. |
| `wasmkeep_witness_fsync_seconds` | histogram | none | The time the witness store spent in fsyncs for one call that wrote anything. |
| `wasmkeep_upload_budget_bytes_in_use` | gauge | none | Bytes of the node's budget of segments in flight, in use now. |
| `wasmkeep_budget_share_part` | gauge | `budget` (`uploads`, `witness`, `restore_reads`, `restore_megabytes`), app | Each app's equal part of a shared budget; half of it is a floor never lent. |
| `wasmkeep_budget_share_in_use` | gauge | `budget`, app | What each app holds now of a shared budget. |
| `wasmkeep_plain_events_dropped_total` | counter | `reason` (`stop`, `failure`, `lapse`, `lost_lease`, `panic`, `app_deleted`, `unbarriered`) | Events whose writes were committed but not acknowledged when a batched hold ended without a flush. |

## Front and static assets

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_front_requests_total` | counter | app, `outcome` (`ok`, `handoff`, `busy`, `unconfigured`, `cpu_budget`, `wall`, `trap`, `no_response`, `client_gone`) | Front requests. |
| `wasmkeep_front_request_seconds` | histogram | app | How long front requests took, to the response's last byte. |
| `wasmkeep_front_cpu_seconds` | histogram | app | Guest CPU time each front request was charged against its budget. |
| `wasmkeep_front_fuel` | histogram | app | Wasmtime fuel units each front request consumed; excludes host work. |
| `wasmkeep_front_slots_in_use` | gauge | none | Front requests running now. |
| `wasmkeep_front_calls_total` | counter | app, `outcome` (`ok`, `busy`, `timeout`, `failed`) | `actors.call` from the front. |
| `wasmkeep_connect_calls_total` | counter | app, `binding`, `kind`, `outcome` (`ok`, `error`, `not_allowed`, `unavailable`, `timeout`, `unknown_outcome`, `too_large`) | Connector calls. |
| `wasmkeep_connect_call_seconds` | histogram | app, `binding`, `kind` | How long connector calls took. |
| `wasmkeep_connect_pool_connections` | gauge | app, `binding`, `state` (`idle`, `in_use`, `closing`) | A binding's pool connections. |
| `wasmkeep_connect_pool_wait_seconds` | histogram | app, `binding` | Waits for a connection. |
| `wasmkeep_connect_connects_total` | counter | app, `binding`, `outcome` (`ok`, `refused`, `tls`, `auth`, `failed`) | Connections opened or not. |
| `wasmkeep_connect_errors_total` | counter | app, `binding`, `kind`, `error` (`not_allowed`, `unavailable`, `timeout`, `unknown_outcome`, `too_large`, `sql`, `server`, `no_responders`, `jetstream`, `bucket`, `conflict`) | Connector calls that failed, by the failure's kind. |
| `wasmkeep_connect_failovers_total` | counter | app, `binding`, `change` (`primary`, `server`, `topology`, `moved`) | Changes of server a binding followed. |
| `wasmkeep_connect_breaker_state` | gauge | app, `binding` | The binding's breaker on this node: 0 closed, 1 open, 2 half-open. |
| `wasmkeep_connect_breaker_trips_total` | counter | app, `binding` | Times the binding's breaker opened. |
| `wasmkeep_connect_lent_connections` | gauge | app, `binding` | PostgreSQL connections lent to open transactions. |
| `wasmkeep_connect_begin_wait_seconds` | histogram | app, `binding` | How long a transaction's `begin` waited for its connection. |
| `wasmkeep_connect_rollback_seconds` | histogram | app, `binding` | How long a transaction's rollback took, until its connection was given back or closed. |
| `wasmkeep_connect_rollbacks_total` | counter | app, `binding`, `reason` (`rollback`, `timeout`, `event_end`, `dropped`, `commit_refused`, `broken`, `closed`) | Transactions across calls rolled back. |
| `wasmkeep_connect_pool_total` | gauge | app, `binding` | A binding's `pool-total` in the version this node runs (ADR 0055). |
| `wasmkeep_connect_pool_claim` | gauge | app, `binding`, `state` (`confirmed`, `asked`, `part`) | This node's claim for a binding with a total: its bound, what its lease shows, and what the split gives it. |
| `wasmkeep_connect_pool_claims_sum` | gauge | app, `binding` | The sum of the claims that count, as of this node's last raise check. |
| `wasmkeep_connect_pool_raises_total` | counter | app, `binding`, `outcome` (`confirmed`, `refused`, `unknown`) | Raises of this node's claim. |
| `wasmkeep_connect_no_share_total` | counter | app, `binding` | Calls answered `unavailable("no pool share")`. |
| `wasmkeep_asset_requests_total` | counter | app, `outcome` | Static asset requests. |
| `wasmkeep_asset_fetches_total` | counter | app, `outcome` | Asset fetches from the bucket. |
| `wasmkeep_asset_bytes_total` | counter | app, `encoding` | Asset bytes served. |
| `wasmkeep_asset_cache_bytes` | gauge | app | Bytes of the asset cache. |

## Files

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `wasmkeep_blob_ops_total` | counter | app, `op`, `outcome` | File calls. |
| `wasmkeep_blob_unanswered_total` | counter | app, `op` (`delete`, `write`) | Deletes and large writes of files with an attempt that got no answer: it may still land. |
| `wasmkeep_blob_bytes_total` | counter | app, `direction` (`in`, `out`) | Bytes of files through the host, node links included. |
| `wasmkeep_blob_links_total` | counter | app, `kind` (`download`, `upload`) | Links to files made. |
| `wasmkeep_blob_links_mode` | gauge | none | 1 when this process presigns downloads, 0 for node links only. |
| `wasmkeep_blob_downloads_open` | gauge | none | Downloads through node links open now on this process. |
| `wasmkeep_blob_node_link_requests_total` | counter | app, `outcome` (`ok`, `expired`, `bad_token`, `wrong_app`, `exists`, `wrong_size`, `busy`, `slow`, `full`) | Node-link requests answered. |
| `wasmkeep_blob_sweeps_total` | counter | app, `outcome` (`swept`, `not_deleted`, `final`, `aged_out`, `failed`, `old_epoch`) | Sweep records of deleted actors' files this node acted on. |
| `wasmkeep_blob_sealed_again_total` | counter | app, `outcome` (`sealed`, `changed`, `stuck`, `failed`) | Files in the clear that this node came to write back encrypted, by tenant, app and outcome. |
| `wasmkeep_blob_stored_bytes` | gauge | app | Bytes of an app's files at its last hourly count. |
| `wasmkeep_blob_stored_files` | gauge | app | Files of an app at its last hourly count. |
