# Monitoring

How to see whether a node is well, what to watch, and where to look when
something is wrong.

| I want to | Go to |
| --- | --- |
| Tell a load balancer which nodes to use | [Health and readiness](#health-and-readiness) |
| Collect metrics with Prometheus | [Metrics](#metrics) |
| Know which numbers matter | [Numbers to watch](#numbers-to-watch) |
| Be told when something breaks | [Alerts worth having](#alerts-worth-having) |
| Find out what is wrong now | [During an incident](#during-an-incident) |
| Read what an app printed | [Read one app's logs](#read-one-apps-logs) |
| Follow one request across nodes | [Traces](#traces) |
| Look up a metric | [Metrics reference](../reference/metrics.md) |
| Look up a status code or an error | [Troubleshooting](troubleshooting.md) |

## Health and readiness

| Path | Answer | Use it for |
| --- | --- | --- |
| `GET /_wasmkeep/ready` | `200 ready`, or `503 not ready` | Load balancers: send traffic here or not |
| `GET /_wasmkeep/health` | `200 ok` while the process accepts requests | Restart the process if it stops answering |

A node is not ready while it starts, once it begins to stop, when it cannot
renew its lease in the bucket, when it cannot run the deployed version, or when
the disk of `--data-dir` is almost full: less than 1 GiB free, or 5% of a
smaller disk.

The answer gives no reason, since clients can read it. The reason is on the
metrics page, as the `wasmkeep_not_ready{reason="..."}` series at 1. When a node
stops for good, `serve` also ends its log with the reason.
[What each reason means, and what to do](troubleshooting.md#node-not-ready).

### A process serving several apps

- Ask for readiness with the app's hostname. The answer is about that app.
- `/_wasmkeep/health` is about the whole process.
- **An app that does not start leaves the others healthy.** Look at
  `wasmkeep_app_up`: it is 0 for that app, and the log says why. All is well
  when `wasmkeep_ready` and every `wasmkeep_app_up` are 1.
- At start, the public port opens once every app has tried to start, or after
  10 s. Until then connections are refused, so a balancer goes elsewhere. A
  cluster node of one app waits in the same way.
- While an app starts again, its hostnames answer `503` with `Retry-After`.

## Metrics

Metrics are off by default. Switch them on with an address of their own:

```bash
wasmkeep serve ... --metrics-listen 127.0.0.1:9100
curl 127.0.0.1:9100/metrics
```

**Bind it to loopback or a private address that only your Prometheus reaches.**
The page needs no password. It shows the names of your apps and classes, and how
busy they are. It never shows the names of actors.

In `prometheus.yml`:

```yaml
rule_files:
  - alerts.yml
scrape_configs:
  - job_name: wasmkeep
    static_configs:
      - targets: ["10.0.0.11:9100", "10.0.0.12:9100", "10.0.0.13:9100"]
```

Use the job name `wasmkeep`: an alert rule looks for it. Keep stopped nodes in
the list, or nothing tells you that they are down.

**A scrape that gets `421`** names the node in a way that the page does not
accept. This stops web pages from reading it through a browser. Accepted are:

- an IP address, or `localhost` and names under it;
- a name that you allow with `--metrics-host node1.internal`, which you can
  repeat (`metrics-hosts` under `[listen]` in a
  [node file](../reference/node-file.md));
- a name without dots, such as a Compose service (`wasmkeep:9100`), if the page
  is not bound to loopback.

The page serves up to 16 scrapers at once. Each has 10 s to send its request.
A connection lasts at most 60 s.

## Numbers to watch

| Watch | When it moves | Do |
| --- | --- | --- |
| `wasmkeep_ready` | 0: the node gets no traffic | Read the reason in `wasmkeep_not_ready` and [act on it](troubleshooting.md#node-not-ready) |
| `wasmkeep_app_up` | 0: an app does not run | Read the node's log |
| `wasmkeep_node_lease_failures_total` | Above 0: the node has trouble reaching the bucket. After two in a row it can lose all its actors | Check the bucket and the network, then the node's CPU |
| `wasmkeep_bucket_requests_total{status="error"}` | Rises: the bucket refuses, is slow or is unreachable | Check credentials, rights, throttling and the provider's status |
| `wasmkeep_durable_write_seconds` | p99 above 1 s: callers feel a slow bucket | See [slow writes](#writes-are-slow) |
| `wasmkeep_events_total{outcome="failed"}` | Rises: your code crashes, returns an error or is cut | Read the log of the class; roll back if it began with a deploy |
| `wasmkeep_admission_refused_total` | `capacity`, `overloaded`: too much work. `unavailable`: the node cannot run the actor | See [refused requests](#requests-are-refused) |
| `wasmkeep_failovers_total`, `wasmkeep_node_fences_total` | Rise: a node died or was cut off | Find which one, and why. Normal after you kill a node |
| `wasmkeep_failover_waits_total{outcome=~"expired\|over_cap"}` | Rises: callers got a 503 during a takeover | Compare `--failover-wait-secs` with the takeover time |
| `wasmkeep_actors_resident` | Near `--max-instances`: the node is full | [Is the node full?](#is-the-node-full) |
| `wasmkeep_runtime_schedule_lag_seconds` | Not near zero: the node is short of CPU | Find what uses the CPU, or add a node |
| `wasmkeep_witness_owed_oldest_seconds` | Above 600: confirmed writes are on this disk alone | **Keep the data directory.** Read the log |

Watch your [backups](backup-and-restore.md) too. A node knows nothing of them.
`wasmkeep backup schedule --metrics-file FILE` writes the time of the last
verified copy for node_exporter, and `WasmKeepBackupStale` alerts on it. If you
run `backup create` from your own timer, watch its exit status, and check with
`wasmkeep backup list --from ARCHIVE` that the newest `complete` run with
`0 failed` is recent enough.

## Is the node full?

`wasmkeep_admission_refused_total{reason="capacity"}` rises when the node has no
room for one more actor or WebSocket. The caller gets a 503 with `Retry-After`,
and should wait that long and retry a limited number of times.

First the node puts idle actors to sleep. A request waits up to 250 ms for that.
If refusals go on, raise the limit that was reached, or add a node:

| Limit | Set by | Compare |
| --- | --- | --- |
| Actors in memory | `--max-instances`, 1,000 by default, less the front's part | `wasmkeep_actors_resident` |
| WebSockets | [Socket options](../reference/socket-limits.md) | `wasmkeep_socket_sessions` with `wasmkeep_socket_limit_effective` |
| Open files | `LimitNOFILE` or `ulimit -n` | `wasmkeep_socket_limit_requested` with `wasmkeep_socket_limit_effective` |
| Bytes for slow clients | `--max-queued-bytes-per-node`, 1 GiB by default | `wasmkeep_socket_queued_bytes` with `wasmkeep_socket_queued_bytes_limit` |

### Open files

An actor in memory needs three open files, a connection one, and a socket
session two. At start the node raises its own limit as far as the system allows.
If that is still too low, it lowers its other limits and says so in the log.

Set `LimitNOFILE=65536` in the systemd unit, or `ulimit -n 65536`.
[The exact sums](../reference/socket-limits.md). They leave out some files, such
as outbound connections, so watch the process's real number too.

### Memory

Count about 250 KB for a small Rust actor and 740 KB for a TypeScript one, plus
the compiled classes ([benchmarks](../about/benchmarks.md)). Rooms with many
sockets need [much more](../reference/socket-limits.md#room-memory-after-clients-leave).

- Memory does not fall as soon as actors sleep. On Linux with glibc, the node
  gives memory back when its activity has fallen to half its peak. It checks
  every 60 s (`--idle-memory-trim-secs`; 0 turns this off).
- The metrics page does not show the process's memory. Read it on the machine:

```bash
pid=$(pidof wasmkeep)
grep VmRSS /proc/$pid/status
```

- On Linux, WasmKeep turns transparent huge pages off for itself, since they can
  double an actor's memory. `--transparent-huge-pages system` keeps the system's
  setting. In `/proc/$pid/status`, `THP_enabled: 0` means off.

## Alerts worth having

Load [`deploy/prometheus/alerts.yml`](../../deploy/prometheus/alerts.yml) with
`rule_files`. Its times and thresholds are a starting point: adjust them to your
traffic. One cause can fire two alerts, so group them by `instance` in
Alertmanager. If several clusters share a job, give each a `cluster` label.

**Critical: wake someone.**

| Alert | Fires when | Do |
| --- | --- | --- |
| `WasmKeepNodeDown` | Prometheus could not scrape a node for 1 minute | Check the process and the machine |
| `WasmKeepNodeNotReady` | A node was not ready for 2 minutes | [Read the reason](troubleshooting.md#node-not-ready) |
| `WasmKeepLeaseLost` | A node had no valid lease for 2 minutes | Check the bucket from that node |
| `WasmKeepAppDown` | An app did not run for 2 minutes; the node's other apps may | Read the node's log. An app that you deleted stays at 0 until you take it out of the node file |
| `WasmKeepAppRefused` | For 2 minutes, a node could not use an app's version, secrets or encryption key | Read the log: it names the version or the missing key |
| `WasmKeepDiskAlmostFull` | The data disk was almost full for 2 minutes | Grow the disk. **Delete no actor or witness files** |
| `WasmKeepWitnessOwed` | Confirmed writes have waited over 10 minutes for the bucket | **Keep this node's disk**: it may have the only copy. Read the log |
| `WasmKeepWitnessDiskOlder` | A node was started from an older copy of its disk | [Bring the right disk back](cluster-operations.md#a-witness-with-an-older-disk) |

**Warning: look at it today.**

| Alert | Fires when | Do |
| --- | --- | --- |
| `WasmKeepNodeLeaseWriteFailing` | A lease write failed in the last 5 minutes | Check the bucket from that node |
| `WasmKeepBucketErrors` | Bucket requests kept failing for 5 minutes | Check credentials, throttling and the provider |
| `WasmKeepDurableWritesSlow` | The p99 was above 1 s for 5 minutes | [Writes are slow](#writes-are-slow) |
| `WasmKeepEventsFailing` | Over 1% of a class's events failed for 5 minutes | Read the log of the class |
| `WasmKeepNodeFenced`, `WasmKeepFailover` | A node was shut out, or its actors were taken over, in the last 15 minutes | Find which node stopped, and why. Normal if you killed it |
| `WasmKeepFailoverWaitsFailed` | Callers got a 503 during a takeover, in the last 15 minutes | Look at `outcome`: the wait was too short, or too many waited |
| `WasmKeepNodeAlone` | Only one node of an app was seen for 10 minutes, and more in the last day | Check the scrape targets, then the other nodes |
| `WasmKeepAdmissionRefused` | Requests were refused for 5 minutes: `capacity`, `overloaded` or `wrong_app` | [Requests are refused](#requests-are-refused) |
| `WasmKeepAdmissionUnavailable` | A node could not run actors for 15 minutes | Read its log. A few during a deploy are normal |
| `WasmKeepPoolFull` | A connection's pool was full for 5 minutes. Only with `pool-total` | Look for long transactions and blocked queries |
| `WasmKeepClockOff` | A clock was over 1.5 s from the other nodes' for 5 minutes | Repair the machine's time service (`timedatectl`, `chronyc tracking`). [How far is safe](../protocols/leases.md#a-clock-that-is-off) |
| `WasmKeepCertificateEnding` | A certificate ends within 14 days | [Renew it](../deploy/https.md) |
| `WasmKeepCertificateRefused` | For an hour, a node refused a new certificate. It serves the one before | Read the node's log |
| `WasmKeepCertificateNotOrdered` | Every order for a hostname failed for a day | `wasmkeep cluster status` says why. [What to do](../deploy/https.md#when-it-does-not-work) |
| `WasmKeepStateKeysDenied` | A node could not read an app's encryption keys for 3 minutes | Give it GET and LIST on `formats/TENANT/APP/state-keys/` |
| `WasmKeepResealStuck` | Encrypting old history was stuck for 10 minutes | Read the log. Some data may still be in plain text |
| `WasmKeepBackupStale` | The last verified backup is too old, or its time is missing. A backup that never reported to Prometheus does not fire it | Check the backup service and the clock |

After you edit the rules, check them from the root of the repository:

```sh
promtool check rules deploy/prometheus/alerts.yml
promtool test rules deploy/prometheus/alerts.test.yml
```

## Grafana dashboard

Import [`deploy/grafana/wasmkeep.json`](../../deploy/grafana/wasmkeep.json)
(Dashboards, New, Import) and choose your Prometheus. It needs Grafana 10 or
later. It shows readiness, events and failures, wakes, bucket requests, slow
writes, failovers and refusals, by node and by class.

To try it first, the
[Compose example](../../deploy/compose/README.md#with-prometheus-and-grafana)
starts three nodes with Prometheus, the alerts and the dashboard.

## During an incident

Start with these, in this order:

1. `wasmkeep_ready` and `up` for every node.
2. `wasmkeep cluster status`: the nodes, their leases and their warnings.
3. Bucket errors and lease failures. Many problems begin at the bucket.
4. The log of the node that looks wrong.

Compare the same period on every node. Names below leave out the `wasmkeep_`
prefix; the [metrics reference](../reference/metrics.md) explains each.

### Writes are slow

Is it the bucket or the node? Compare `node_lease_write_milliseconds` with
`runtime_schedule_lag_seconds`:

| Lease writes | Scheduling lag | It is |
| --- | --- | --- |
| Slow | Near zero | The bucket or the network |
| Slow | High | The node: look at its CPU, at steal and at the events that run |
| Fast | High | The node, and its lease writes will be late next |

For the bucket, `bucket_request_seconds` shows which operation is slow, and
`segment_upload_retries_total` whether the link is unreliable. For
[peer-held](../protocols/witnesses.md) classes, also look at the share of
`witness_tenures` with `level="strict"`, and at `witness_backlog_waits_total`.

### One class is slow

Each actor handles one event at a time, so events wait behind each other. Compare
these for the class:

1. `mailbox_wait_seconds` is high: events wait for their turn. Something else
   keeps the actor busy. Steps 2 to 4 say what.
2. `event_duration_seconds` is high: your handler is slow. The `kind` label says
   which: `alarm` for a long alarm, `fetch` for a request. Waiting for a database
   or another service is included.
3. `mailbox_host_work_seconds` is high: WasmKeep is busy with the actor.
   [`work`](../reference/metrics.md#work-of-the-host) says on what.
4. `event_start_rule_wait_seconds` is high, in a batched class: writes wait for
   the bucket.

These overlap. Do not add them up to get the time of a request. For the p99 of a
handler:

```promql
histogram_quantile(0.99,
  sum by (tenant, app, class, kind, le) (
    rate(wasmkeep_event_duration_seconds_bucket[5m])
  )
)
```

If one actor is simply too busy, [split its work](../build/hot-actors.md).

### Requests are refused

- `admission_refused_total` says why
  ([the reasons](../reference/metrics.md#refused-requests)). For `capacity`, see
  [Is the node full?](#is-the-node-full)
- `admission_unavailable_total` splits `unavailable` by cause.
- `rate_limit_requests_total` and `app_limit_refusals_total`: your own limits
  were reached. Look at who calls before you raise them.
- `signatures_bad_total` or `signatures_before_start_total` rises steadily:
  [check the clocks](troubleshooting.md#signature-refusals).

### Nodes lose each other

- `heartbeat_age_milliseconds` near 10,000: heartbeats come too late to be
  trusted. The bucket is slow for the writer or for the reader.
- `node_lease_conflicts_total{found="older"}` again and again, or
  `clock_offset_milliseconds` far from 0: a clock is wrong.
- `releases_after_lapse_total`: a node lost its lease and gave actors away
  without a failover. Look for its `node_lease_failures_total`.

### The database is slow

- `connect_pool_wait_seconds`: calls wait for a free connection.
- `connect_breaker_state` at 1: the server does not answer.
- `connect_rollbacks_total` with `timeout` or `event_end`: your code leaves
  transactions open.
- `connect_no_share_total`: `pool-total` leaves this node nothing.

### Data looks old or missing

- `restore_failures_total` rises: the log line `restore failed` names the actor.
- `plain_events_dropped_total`: writes that were not confirmed can be lost.
- `gated_answers_unknown_total`: callers do not know whether their write was
  kept.
- `sealed_writes_refused_total`: a node lacks the app's encryption key.
- `witness_takeover_waits_total`: an actor
  [waits for its witness](cluster-operations.md#an-actor-that-waits-for-its-witness).

`wasmkeep cluster verify` checks what the bucket holds.

### Sockets close

- `websocket_owner_closes_total`: actors moved. Normal in a drain or a restart.
- `socket_queue_refused_total`: clients read too slowly.
  [What each scope means](../reference/socket-limits.md#queued-bytes).
- `channel_closes_total` with `stalled`, `slow` or `credit`: clients that do not
  read, or a client library that sends too much.

If the records themselves look incomplete, check `log_lines_dropped_total`,
`guest_log_dropped_total` and `trace_spans_dropped_total`.

## The node's log

`serve` and `dev` write to stderr. `RUST_LOG` sets the detail, for example
`RUST_LOG=debug`. `--log-format json` writes one JSON object for each line.

If the reader is too slow, the node drops lines and goes on serving. A warning
then says how many were lost, and `wasmkeep_log_lines_dropped_total` counts them.

### What actors print

What an actor or the front writes to stdout or stderr goes to the node's log,
with the app and the actor. The front is `actor=_front`.

```text
INFO wasmkeep::guest: guest output app=acme/shop actor=orders/42 stream="stdout" line="order 42 shipped"
```

- **Actors can print secrets and personal data.** Protect the log, and every
  place you send it to.
- Each actor may print 50 lines a second (`--guest-log-rate`), with bursts of
  twice that. An app may print 1,000 and the process 5,000. More is dropped, and
  a warning says how many. `--guest-log-rate 0` drops everything.
- A line is cut at 4 KB. It appears when it ends with a newline, or when the
  actor leaves memory.
- Quotes, control characters and the like are escaped, so an actor cannot fake
  a log entry.
- To keep only the warnings about dropped lines, set
  `RUST_LOG=info,wasmkeep::guest=warn`. To hide them too, use
  `wasmkeep::guest=off`.

## Read one app's logs

`wasmkeep logs` reads one app's lines from the systemd journal, on one node or
on all.

**On one node.** Start `serve` with `--log-format json`, in a unit that runs
only WasmKeep. Then, with an account that can read the system journal:

```sh
wasmkeep logs --local --app acme/shop --since 10m
```

It reads `wasmkeep.service`; `--unit shop.service` reads another. `--since` takes
from one second to 31 days, and is ten minutes by default. The journal must allow
lines of at least 32 KiB, as it does by default.

**On several nodes.** List them, up to 64, in a file on your machine:

```toml
[nodes.a]
host = "shop-a"
unit = "wasmkeep.service"

[nodes.b]
host = "shop-b"
unit = "shop.service"
```

```sh
wasmkeep logs --app acme/shop --nodes ops.toml --since 10m --follow
wasmkeep logs --app acme/shop --nodes ops.toml --actor orders/42 --level warn --json
```

```text
12:04:01 b orders/42 stderr info "timeout"
c unreachable, partial
```

`host` is an alias in your SSH config. Set its `HostName`, `User`,
`IdentityFile` and `IdentitiesOnly yes`, and check each host's key first:
WasmKeep refuses unknown hosts.

On each node, make an account for this alone, without a password login. It must
be able to read the system journal. Let only an administrator change its files,
its `PATH` and the `wasmkeep` program, and give it no other key. Put this on one
line in its `authorized_keys`, with the `unit` that `ops.toml` has for this node:

```text
restrict,command="/usr/local/bin/wasmkeep logs --read-journal --app acme/shop --unit wasmkeep.service" ssh-ed25519 PUBLIC_KEY
```

The key can then read that app in that unit, and nothing else. **Whoever has it
can read everything the app printed, secrets included.** The account itself can
read the other units: protect it too.

Good to know:

- Times are UTC. With `--follow`, late lines can appear out of order.
- `--level` is a minimum. What actors print is `info`, stderr included.
- `unsupported`: no JSON log was found in that node's unit.
- If a node cannot be read, the others go on. The command then warns on stderr
  and exits with an error. It also warns when the journal has lost lines.

## Saved app usage

A node saves each app's [usage counters](../reference/metrics.md#live-app-usage)
every five minutes and at a clean stop. They survive restarts, and the deletion
of the app.

```bash
wasmkeep app usage --app acme/shop --bucket s3://example/prod
wasmkeep app usage --all --month 2026-11 --bucket s3://example/prod --csv
wasmkeep app usage --all --day 2026-12-27 --data-dir .wasmkeep/data --json
```

You get requests, run time, SQLite time, actor-hours, bucket calls and bytes
sent to clients. `--json` and `--csv` give every counter
([units](../adr/0059-saved-app-usage.md#text-form)); read CSV columns by name,
since there may be more later.

- Dates are UTC. Without one, you get this month. The last 13 months are kept.
- On one server without a bucket, use `--data-dir`. Classes given on the command
  line are `default/default`.
- **Read the warnings before you use the totals.** They name objects that could
  not be read and periods without a record. The exit status stays 0. A crash can
  lose a little over five minutes, and a node that died before its first save
  leaves no trace.
- It does not estimate storage, or your provider's bill. An app that takes over
  the name of a deleted one adds to the same report.

If the log says that usage cannot be saved, check write access to `usage/` in
the bucket, or the free disk space. The node keeps counting and tries again.

## Traces

Tracing is off by default. To send traces to an OpenTelemetry collector:

```bash
wasmkeep serve ... --otlp-endpoint http://collector:4318 --trace-sample 0.01
```

| Setting | Meaning |
| --- | --- |
| `--otlp-endpoint` | The collector. OTLP over HTTP, protobuf |
| `--trace-sample` | The share of requests, alarms and socket messages to trace. 0.01 by default: one in a hundred |
| `--trace-trust-incoming` | Let the caller's `traceparent` decide whether to sample. **Only behind a proxy that you control**: on one node it is enough for a client's choice to reach every node |
| `OTEL_EXPORTER_OTLP_HEADERS` | An environment variable for the collector's credentials. Keep them out of the node file |

With `--node-file`, set the first three under
[`[process]`](../reference/node-file.md#keys) instead.

**Give every node the same settings.** A request that crosses nodes is then one
trace. Where a node has tracing off, the trace stops or splits.

**What each span is:**

| Span | What it is | Look at |
| --- | --- | --- |
| `request` | One HTTP request, as the node received it | `method`, `route` (`front`, `actor`, `asset`, `file_link`), `status` |
| `front` | The app's front running for it | `cpu_seconds`, `outcome` |
| `event` | One event of an actor | `tenant`, `app`, `node`, `class`, `actor`, `kind` (`request`, `call`, `alarm`, `socket_open`, `socket_message`, `socket_close`), `woken`, `mailbox_wait_seconds`, `cpu_seconds`, `outcome` |
| `call` | One `actors.call` | `class`, `actor`, `remote`, `status`, `outcome` |
| `hop` | One request to another node | `kind`, `node`, `peer`, `status`, `outcome`, `resent`, `carried` |
| `bucket` | One request to the bucket | `operation` (`get`, `put`, `list`, `delete`, ...), `family` (`wal`, `snapshot`, `owners`, `alarms`, ...), `outcome` |
| `witness` | One call to the node that holds a copy of a `peer-held` class's writes | `call`, `node`, `outcome` |
| `connect` | One call of a [connection](../connect/connections.md) | `binding`, `kind`, `outcome` |

The service name is `wasmkeep`, and `service.instance.id` is the node's id.
Traces contain actor names. They contain no paths, query strings, headers,
bodies or bucket keys. Background work is not traced.

**Why was this request slow?** Read down the tree:

| You see | It means |
| --- | --- |
| A long `front` beside a short `event` | The front's code is slow. Look at `cpu_seconds`. |
| A large `mailbox_wait_seconds` on `event` | The actor is busy: the event waited behind others ([busy actors](../build/hot-actors.md)) |
| `woken` is true, with `bucket` spans `get` of `snapshot` and `wal` | The actor was restored from the bucket first |
| A long `bucket` span `put` of `wal` | A durable write waited for the bucket |
| A `hop`, with a `request` of another node under it | The actor runs on another node |

Log lines about a sampled request carry its `trace_id`.

Your code gets a `traceparent` header, and can pass it on to other services. For
`actors.call` the node sets it. It is left out if it would make the request head
too large.

A slow collector never slows a request: the node drops spans past 2,048 waiting.
Watch `wasmkeep_trace_spans_dropped_total` and
`wasmkeep_trace_exports_total{outcome="error"}`. The exporter uses no proxy,
follows no redirect and does not compress.
