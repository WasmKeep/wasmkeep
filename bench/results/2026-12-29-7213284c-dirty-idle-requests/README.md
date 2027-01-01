# Bucket requests at rest and on one actor call

Linux, Rust 1.99.1, version 0.27.0. The `commit` column is the base
`7213284c3` in all three idle runs. [Before](before.csv) used the unchanged server
and [after](after.csv) used that base plus the uncommitted changes to
scheduled reads. The [request trace](operations.csv) was identical on both
builds for all 15 cases below. Turn zero means no request. Requests on the
same turn went out together.

## Three processes at rest

[The driver](../../idle-requests.py) ran three local processes, the debug
CLI and a release build of the counter, against Moto 5.2.5 on loopback.
Each process served every app. Default periods, no actor traffic, 40 s
warmup after readiness, one 120 s window per size and build. Independent
fixtures ran concurrently on a shared machine. These counts measure
calls. They cannot predict provider latency or cost.

Requests per second per process, averaged over the three. The
[0.18.0 measurements](../2026-12-23-d542bfc6-idle-bucket-requests-loopback-3nodes-2min.csv)
and both new wire columns include the collector. Both model columns here
exclude collector and usage work, as in the
[cluster guide](../../../docs/operate/cluster.md#what-an-idle-cluster-asks-of-the-bucket).

| Apps | 0.18.0 wire | Prior model | Before wire | New model | After wire | Change |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 2.53 | 2.50 | 2.539 | 2.50 | 2.575 | +0.036 |
| 2 | 5.25 | 5.20 | 5.256 | 4.62 | 4.731 | -0.525 |
| 5 | 14.63 | 14.50 | 14.819 | 10.97 | 11.139 | -3.681 |
| 10 | 34.28 | 34.00 | 34.592 | 21.55 | 21.628 | -12.964 |

All three processes together, including any usage pass. Each pair is
before / after. Server counters and proxy snapshots are taken separately.
The paired baseline counted one more PUT with one app and two more
node GETs with ten at the server than at the proxy. Each key passed its rate check and every family was within the
driver's ten-request allowance between snapshots.

| Apps | Wire total | Server total | GET `nodes/*` | GET control/changed | LIST nodes/ | LIST control/drain/ | Usage PUT | HEAD |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 914 / 927 | 915 / 927 | 399 / 405 | 120 / 120 | 21 / 23 | 6 / 6 | 1 / 3 | 0 / 1 |
| 2 | 1892 / 1703 | 1892 / 1703 | 864 / 810 | 240 / 120 | 40 / 23 | 12 / 6 | 0 / 6 | 0 / 1 |
| 5 | 5335 / 4010 | 5335 / 4010 | 2745 / 2010 | 600 / 120 | 103 / 22 | 30 / 6 | 15 / 10 | 1 / 1 |
| 10 | 12453 / 7786 | 12455 / 7786 | 7281 / 3960 | 1200 / 120 | 203 / 20 | 60 / 6 | 30 / 0 | 1 / 0 |

With ten apps the regular heartbeat rounds already read each of 30 nodes
once per process every 3 s. Discovery read all 30 again **per app** every
30 s. Sharing discovery saves 9 GET/s per process. One control poll saves
another 3 GET/s. The remaining savings are LISTs of nodes, including the
separate lease removal pass, and drains. An extra app now adds 2.12
requests/s in the model before collector and usage work. The app change markers, alarms, file usage, intents under each app and
lease renewals all still scale with app count.

With one app there was no duplicate to remove. Of the 13 extra calls
in the second window, two were usage PUTs, eight were two additional
membership sweeps (one LIST and three GETs each), two were the elected
writer's HEAD and LIST, and one was a lease PUT at the window boundary.
The initial one-app baseline also saw 927 calls.

### Reproducing the counts

Run the [idle benchmark](../../README.md#bucket-requests-at-rest) with
`--binary target/debug/wasmkeep` and the corresponding model. The two
groups were `--apps 10,1` and `--apps 5,2`. The files combine those rows
in app-count order, use LF and replace each random usage process suffix
with 32 zeros. Filter `source` to one of `wire`, `metric` and `model`.
The CSV model includes the collector and amortizes usage. One usage
sample can bring the day's cleanup into a two-minute window, with a
membership listing and reads per process, plus one HEAD and usage LIST
on the elected process. A pilot exposed the missing HEAD in the old
model. All three idle runs include that correction. For the paired
baseline, use the same driver and replace its `model` function with
the one from `7213284c3` plus that daily HEAD on process a.

The [initial baseline](initial.csv) with the Python proxy's default
backlog of five measured 2.575, 5.336, 14.631 and 34.264 requests/s.
Its ten-app window had no usage pass. The repeated baseline caught one,
which explains most of the difference between the two measurements.

The first ten-app repeat on the changed build failed the rate check.
One process made 62 GETs of one node against 44 expected. The fixture
log shows two bursts of nine additional listings a second after discovery.
A listing still outstanding at the scheduled deadline makes each
waiter read independently. The proxy can receive 32 connections at once
from the heartbeat reader alone. We repeated **both** builds with a
backlog of 128, keeping the original per-key tolerances. Slow buckets
can still incur these extra requests. The table describes steady state.

With ten apps the original
model predicts 34.278 requests/s including the collectors and excluding
usage. The new one predicts 21.628 on the same basis, a decrease of 36.9%.

## One operation at a time

[The ledger](../../../crates/wasmkeep-server/tests/request_ledger.md)
checks two nodes in one test process against an in-memory bucket.
[The recorder](../../../crates/wasmkeep-server/tests/support/operations.rs)
holds each group until 60 ms of quiet (400 ms in the slow read), then
releases it together. It follows the trace and actor keys. These turns
exclude network hops between nodes and background membership traffic,
including a fresh listing the encryption check can require once per lease
epoch. The `bench/ledger` guest checks survival of acknowledged IDs.
Identical first-create traces from repeated setup appear once in the CSV.

```sh
cargo nextest run --offline --locked --build-jobs 8 -p wasmkeep-server \
  --test request_ledger --test-threads 8 --success-output immediate
```

| Operation | Turns through answer or completion | Later |
| --- | ---: | --- |
| First create in the app on this node | 16 (17 requests) | PUT WAL |
| Create | 7 | PUT WAL |
| Resident read | 0 | none |
| Forwarded read after 2 s or first with a slow bucket | 1 | none |
| Forwarded under 1 s or every 0.7 s | 0 | none |
| Strict plain write | 0 | PUT WAL |
| Strict durable write | 1 | none |
| Sleep after writing / clean / parked | 3 / 1 / 2 | none |
| Wake released here / elsewhere / parked | 4 / 5 / 3 | none |

The [0.18 measurements](../../../docs/about/measurements.md#single-operations-behind-a-delay)
still describe the seven-turn create and both released wakes. The first
create now waits for 16 turns. Its two format checks start together
(`cluster/lease_hold.rs:854`). The seventeenth turn in the trace is after
the answer. No delayed-bucket latency was measured here.

### Where the turns go

Lines refer to `7213284c3`, relative to `crates/wasmkeep-server/src/`.
`C/` means `crates/wasmkeep-cluster/src/`. Each row follows the row above
it in the same column. A dash skips that row.

| First | Later create | Request and reason | Source |
| ---: | ---: | --- | --- |
| 1 | 1 | GET owner to route | `actor/routing.rs:286`, `C/node_lease.rs:3785` |
| 2 | – | GET recorded-head format and GET state-keys/current together | `cluster/lease_hold.rs:1450`, `state_keys.rs:954` |
| 3 | – | LIST state-keys after a missing current key | `state_keys.rs:991` |
| 4 | – | GET upgrade floor to check for a sealing mark | `cluster/sealing.rs:1096`, `state_keys.rs:875` |
| 5 | 2 | GET owner under the acquisition lock | `C/node_lease.rs:3514` |
| 6 | 3 | LIST actor history to find the highest generation | `replica/restore.rs:758` |
| 7 | 4 | GET generation-floor | `C/generation_floor.rs:375,181` |
| 8 | – | LIST app directories to rule out old state | `C/generation_floor.rs:330` |
| 9 | – | GET deleted | `C/generation_floor.rs:345` |
| 10 | – | GET restoring | `C/generation_floor.rs:353` |
| 11 | – | PUT the absent generation floor conditionally | `C/generation_floor.rs:434` |
| 12 | – | GET deleted again | `C/generation_floor.rs:447,345` |
| 13 | – | GET restoring again | `C/generation_floor.rs:447,353` |
| 14 | 5 | PUT absent owner conditionally with the new generation | `C/node_lease.rs:3529` |
| 15 | 6 | LIST history under the new hold for restore | `replica/restore.rs:1369` |
| 16 | 7 | PUT first snapshot | `actor/state.rs:1639`, `replica/snapshots.rs:722` |

* A released wake takes the routing and acquisition GETs, replaces the
  version it read (`C/node_lease.rs:3576`), then lists for restore.
  The other node also reads the snapshot (`replica/restore.rs:1780`).
  A parked wake keeps the acquisition GET and skips routing. A forwarded
  read with no usable hint takes just the routing GET.
* The WAL PUT is `replica/upload.rs:699`. Only the durable write here
  waits for it. Sleep after writing puts an idle snapshot, lists for
  collection and releases by version (`replica/snapshots.rs:553`,
  `replica/collect.rs:73`, `C/node_lease.rs:3873`). A clean sleep only
  releases. A parked sleep does the first two and keeps the record.

### What could overlap

Within each pair of fence reads (9–10 and 12–13), both GETs can start
together if deletion still takes precedence, errors fail closed and the
pairs stay on opposite sides of the conditional PUT. That can spend an
extra GET on a deleted app. The state-key folder probe could start alongside
the current-key GET, but an early empty listing cannot prove absence after
a missing GET. Keep the ordered confirmation in that case.

Do not move a generation-floor read ahead of the history scan without
accounting for removal raising the floor and deleting history between
them. The pre-acquisition listing cannot prove the post-acquisition chain.
Keep both owner reads as well. The routing result predates the actor lock
and could straddle a hold by this same process. Reusing it would need a
separate proof of continuity, as the ledger explains. No unconditional
omission identified. None of these paths changed.
