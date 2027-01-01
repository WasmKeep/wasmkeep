# 0056. Storage efficiency: objects and bucket requests per actor and per cluster

- Status: accepted (2026-12-18; proposed 2026-12-15) for its `0.17` stage
  ([section 5](#5-staging-and-measurement)): the targets of section 2 and
  the options staged there are what `0.17` builds toward. Parts shipped in
  0.16.1 and 0.17.0; see the implementation status below. The later stage
  is listed and not decided. A design record: it sets
  targets and ranks options. Each option that changes a protocol gets its
  own amendment or record when it is built, and none of them is accepted
  by this one.
- Milestone: `0.17` (the releases that follow `0.16`, whatever their
  numbers) for the design-level items; a later tuning pass on the
  finished feature set, before `1.0`, for the rest.
- Follows: [ADR 0007](0007-replication-protocol.md) (segments, snapshots),
  [ADR 0012](0012-bucket-garbage-collection.md) (collection),
  [ADR 0020](0020-one-lease-per-node.md) (node leases, heartbeats),
  [ADR 0034](0034-batched-plain-writes.md) (batched writes),
  [ADR 0038](0038-several-apps-per-process.md) (one lease per app),
  [ADR 0042](0042-compacting-an-idle-actors-history.md) (idle compaction),
  [ADR 0046](0046-a-write-acknowledged-once-another-node-holds-it.md)
  (peer-held writes) and
  [ADR 0054](0054-ownership-records-that-are-removed.md) (removal).
- Amends: nothing. The records above are amended by the options, one at
  a time, when each is built.
- Issues: #669 (removal throughput). #566 (host-call overhead) is not a
  storage matter and is out of scope here.
- Statements marked *(inferred)* were not read in the code. Figures
  marked **est.** are derived, with the formula beside them.

**Rule of this record:** no redesign of the core. One object per
acknowledged segment, conditional creates, leases in the bucket and
listing order as transaction order all stay. A change to them needs
numbers that the options below cannot reach.

Prices used for scale: a write-class request (PUT, and LIST on most
providers) at $0.005 per 1,000, a GET at $0.0004 per 1,000, a month of
30 days. A LIST costs as much as 12.5 GETs. Storage is under 1 % of every
bill measured; requests are the bill.

### Implementation status (2026-12-20)

The release numbers below identify shipped changes, not proof that every
numerical target in this record has been met.

- **0.16.1:** request attribution by key family and its harness support
  (option 1), the first removal-throughput step of option 4 (class
  fairness, backlog-dependent parallelism and batched generation-floor
  updates), and the alarm-entry rule from option 5
  ([release notes](../changelog/0.16.md#0161-2026-12-19)). Sharing removal
  work across all live nodes and the remaining tuning are separate work.
- **0.17.0:** shared heartbeat reads (option 2) and the per-app change
  marker (option 3). The marker takes effect after the app's upgrade
  floor is finalized to 0.17
  ([release notes](../changelog/0.17.md#0170-2026-12-20),
  [upgrade guide](https://github.com/WasmKeep/wasmkeep/blob/v0.26.1/docs/deploy/upgrading-to-0.17.md)).
- The measurement rows, later options and conclusions marked unverified
  below remain requirements or proposals, not shipped guarantees.

## 1. Context: where objects and requests come from

### Per actor

| Source | Objects | Requests |
|---|---|---|
| Segment | One per writing event in a `strict` class; one per flight in a `batched` class, carrying several events (ADR 0034) | 1 PUT; measured 1.03 PUTs per durable write, resends included |
| Alarm index entry | One per actor with an alarm | 1 more PUT per segment whose alarm entry changes (ADR 0034: a room that re-arms every round makes two PUTs per segment) |
| Snapshot | One every 64 segments; one at hibernation after 8 segments, or after 1 if the database is at most 256 KiB (ADR 0042) | 1 PUT, then a collection pass: 1 LIST and one DELETE per collected object, in batches of 100 |
| Ownership record | One per actor the app ever had, until removed | Written at each acquisition and each release: at least 2 PUTs and 1 GET per wake *(inferred)* |
| Idle pass | None added | One retention window (1 h by default) after a release that wrote: 1 GET or HEAD of the record, an acquisition, 1 LIST, the deletes, a release |
| Ended index entry | One per ended hold (ADR 0054) | 1 PUT per delete; removed with the record |
| Removal | Removes the record, the last history and the entries, 24 h after the end by default | Measured, **est.**: about 1.6 PUT, 2.8 LIST, 14 GET and 2.9 DELETE per removal (section 2, row 9) |

### Per process and per app

Source-accounted on three local processes, exact keys and statuses
([Bucket requests at rest](../about/measurements.md#bucket-requests-at-rest)).
Per process and second, default 3 s periods:

| Source | One app | Two apps | Note |
|---|---|---|---|
| Node lease | 0.500 PUT | 1.000 PUT | One lease per app (ADR 0038), renewed every 2 s (corrected below) |
| `nodes/*` bodies | 1.000 GET | 4.000 GET | Each app's runtime reads every logical node: **apps² × nodes** |
| `control/changed` | 0.333 GET | 0.667 GET | Usually absent |
| App pointers: `current`, `deleted`, `restoring`, `recreated`, `restored`, `secrets/current` | 2.000 GET | 4.000 GET | Four or five of the six are absent at rest |
| File usage | 0.017 GET | 0.033 GET | |
| LISTs: `nodes/` every 30 s, four intent listings a minute, the alarm sweep | 0.117 LIST | 0.233 LIST | Plus passes on the collecting node |
| **Total** | **0.500 PUT, 0.117 LIST, 3.350 GET** | **1.000 / 0.233 / 8.700** | **2.017 and 4.033 GET/s answered not found** |

**Corrected 2026-12-23:** this table had the lease at 0.333 PUT, one a
heartbeat period (3 s). Since 0.10 it is renewed every 2 s at the defaults
(a quarter of its ttl less its safety margin: ADR 0020, amendment of
2026-11-27), which the measured counts show. What this record derives from
0.333 is low by a third: 1.0 PUT/s for one app on three processes is 1.5,
the three leases' $13 a month are $19.50, and target 6's 1,200 an hour are
1,800. The GETs are those of the measured build, before options 2 and 3:
[the idle model](../operate/cluster.md#what-an-idle-cluster-asks-of-the-bucket) has
today's.

Per app, on its collecting node: idle expiry (every 10 min), the removal
pass (every 10 min), the idle sweep (every 30 min, lists all of
`owners/`), the file sweeps, the removal of released node leases.

### Measured on a three-node test cluster (0.15.0)

Cluster totals per second, from `wasmkeep_bucket_requests_total`, every
status included:

| Profile | PUT | GET | LIST | DELETE | A month at the prices above |
|---|---|---|---|---|---|
| At rest, one app (the model above, three processes) | 1.0 | 10.05 | 0.37 | 0 | about $28 |
| At rest, two apps | 3.4 | 51.5 | 1.1 | 0.2 | about $112 |
| At rest, three apps, one with thousands of ended actors waiting for removal | 5.65 | 99.6 | 2.57 | 1.6 | about $210 |
| Soak: one room, 4,500 sockets, 10 messages a second in total | 12.5 | 99.4 | 2.5 | 2.4 | about $300 |

- About 26 % of GETs under the mixed profile, and 60 % at rest in the
  model, are answered not found. Some providers bill them.
- **The cluster at rest asks about twice what the model says:** 17 GET/s
  per node with two apps against 8.7 modelled, 31 with three against
  16.05. The model has no actors; the cluster has resting actors,
  alarms, sockets and passes. The difference is **not attributed**: the
  counter has no label for what was read.
- One app at rest costs $28 a month on such a bucket, of which the three
  node leases are $13, the listings $4.75 and the GETs $10.4.

### What is bounded, and what is not

- **Bounded:** a served actor's history (collection, one retention
  window behind the newest snapshot); a resting actor's (2 objects after
  its idle pass, up to 9 when the idle snapshot's threshold is not met);
  an ended actor's (nothing, after the removal).
- **Not bounded:**
  1. **An app no node serves.** No pass runs for it: its history is
     never collected, its resting actors never compacted, its ended
     actors never removed. Apps left behind by tests grow a bucket by
     millions of small objects, which nothing reports, and slow every
     copy or listing of the whole bucket.
  2. **Removal against churn.** Measured: about 1,780 removals an hour
     (4 jobs at once, about 4 s each, a 10-minute pause between passes;
     the cap is 6,000). An app ending 20 sessions a second ends 72,000
     an hour. The pass follows `ended/` in key order, so one class's
     backlog delays every class sorting after it (#669).
  3. **The floor at rest.** It does not fall with no traffic, and its
     GET part grows with the square of the apps in a process.
  4. **A busy strict actor.** Objects are the write rate times the
     retention window (3,600 at one write a second), and one PUT per
     write. This is the price of `strict`; `batched` is the answer.

## 2. Targets

All read from `wasmkeep_bucket_requests_total` deltas and bucket
listings. Idle rows (2 to 6) are per process and hour on three nodes,
and their "now" is the source-accounted model of section 1 (three local
processes, a local bucket, an earlier build); the other rows are 0.15.0
on a three-node test cluster.

| # | Measure | Now | Target | Reason |
|---|---|---|---|---|
| 1 | Model against a real cluster at rest | About 2× apart | Within 10 %, every request attributed to a key family | Nothing below can be checked otherwise |
| 2 | Idle GETs, one app | 12,060 | ≤ 6,500 (`0.17`), ≤ 3,600 (the tuning pass) | One change marker replaces six reads (1.78 GET/s); then peer bodies read every 30 s while nothing is held (0.88 GET/s) |
| 3 | Idle GETs, each further app in the process | +19,260 for the second; **est.** +26,460 for the third (the model extended: 9.0 GET/s of peer bodies) | ≤ +6,500, the same for every app | Peer bodies read once per process: apps × nodes, not apps² × nodes (1.0 GET/s), `control/changed` (0.33), the marker and its fallback (0.43) |
| 4 | GETs answered not found | 60 % at rest, 26 % mixed | ≤ 5 % | They are six known keys, not noise |
| 5 | Idle LISTs, one app | 420 | ≤ 180 | Billed as writes; the intents already have a change marker, and a starting node already announces itself |
| 6 | Idle PUTs, one app | 1,200 (the lease) | 1,200 in `0.17`; ≤ 450 only if option 8 is built | The lease period is the failover time; not traded by default |
| 7 | PUTs per acknowledged durable write, `strict` | 1.03 | ≤ 1.05 | The floor is 1; this row guards it |
| 8 | PUTs under the standard soak, above rest | 9.1 PUT/s for 10 messages a second, not attributed: 5.9 of the 12.5 are on a node that does not hold the room | Attributed by family in `0.17`; then at most one segment PUT per acknowledged strict write, and alarm-entry PUTs at most a tenth of segment PUTs | An alarm entry's key carries its time, so an actor that re-arms at every event pays a second PUT and a DELETE per segment |
| 9 | Requests per removal | **est.** 1.6 PUT, 2.8 LIST, 14 GET, 2.9 DELETE (the collecting node less the others, at 1,780 an hour) | ≤ 2 write-class and ≤ 8 GET | At 20 ends a second today's figures are **est.** $1,400 a month; throughput alone would only raise the bill |
| 10 | Removal throughput | 1,780 an hour | Above the end rate up to 72,000 an hour per app, the backlog falling; no class waits more than two passes past its age | #669, and ADR 0054's own soak definition |
| 11 | Objects per resting actor, one retention window and a pass after its last write | 2 history objects and a record; up to 9 and a record | ≤ 3 for 95 % of resting actors, counted from a listing | ADR 0042's bound, never measured across a whole app |
| 12 | Objects of an app no node serves | Unbounded, invisible | Reported: `cluster status` or a CLI listing names each app under the prefix with no live node and its object count *(the count may be sampled)* | An operator cannot delete what nothing shows |

With rows 2, 3 and 5 met, three processes with one app cost about $20 a
month instead of $28, and with three apps **est.** about $60 instead of
the model's $103 (the measured $210 includes the unattributed half).
With rows 2 and 6 at their lowest values, one app costs about $9.

## 3. Options, ranked

Ranked by effect on the bill and on latency against risk. "Proof" is
what must pass before the option ships.

| # | Option | Effect | Touches | Proof |
|---|---|---|---|---|
| 1 | **Attribution.** A `family` label on `wasmkeep_bucket_requests_total`, from the fixed set the trace spans already use (`key_family`); request and object rows in the idle harness and the soak | None by itself; required by every row | Nothing. The label set is fixed, so the series count is bounded | The harness's rule (a source more than 10 % off its model fails) on a real three-node cluster |
| 2 | **Peer bodies read once per process.** One task reads each `nodes/<id>` once a period and every runtime of the process uses that read | Row 3. Two apps: 4.0 to 2.0 GET/s per process; three: 9.0 to 3.0 | ADR 0020's newest-reads rule is already stated per process ("a body the process has already read"); each runtime keeps its own verdicts. ADR 0038: a runtime stopping must not stop the shared reads. ADR 0046: a witness's standing (the words its node announces, the 120 s silence rule) is read from the same bodies, at the same age as today | The lease simulation with two apps per process; the fence watch and failover times unchanged in the cluster tests |
| 3 | **One change marker per app.** Whoever writes `current`, `deleted`, `restoring`, `recreated`, `restored` or `secrets/current` then rewrites `apps/<tenant>/<app>/changed`; a node reads that one key each period, and the six only when it changed, at start, and every minute | Rows 2 and 4: 2.0 to 0.43 GET/s per app, and almost no not-found reads | The tombstone (ADR 0028) and the restore fence (ADR 0033, ADR 0045) are safety reads. Rules: the marker is written after the object and its failure fails the command; a command that waits for nodes to see its object waits from the marker's write, and at least the fallback minute when it cannot prove the marker landed; nodes keep the six reads until the app's upgrade floor says every writer writes the marker (ADR 0043) | A simulation of delete and restore with the marker lost or late; the cluster tests' "stops serving within" bounds unchanged; the idle harness |
| 4 | **Removal that scales and is fair** (#669). Jobs at once grow with the backlog (4 to 16, half the node's restore reads); no pause while a backlog exists; classes taken in turn, not in key order; the work shared by every live node (each takes the entries its id is chosen for). And cheaper: the generation floor raised once per batch, not read and conditionally raised by each removal as today | Rows 9 and 10 | ADR 0054's order (floor, mark, history, mark, entries) is per actor and unchanged. Several removers: the record's unchanged-only acquisition already decides between them. ADR 0045: one floor write covering a batch must land before any removal of that batch | The removal simulation with several removers and a restart mid-batch; a cluster test that ends actors faster than one pass and sees the backlog fall |
| 5 | **Batched writes as the advice for high-rate classes, and cheaper batched segments.** Documentation and `deploy` output recommend `batched` above about one write a second per actor; a minimum time between two segments of one actor (a setting, 0 by default) within `--max-unsent-age`; the alarm entry kept when the due time moves later by less than a sweep period (today every new time is a new key: a PUT and a DELETE), and the minimum interval never applied to a `peer-held` class, whose backlog bounds (4 MiB, 2 s) stand | Rows 7 and 8; objects of a busy actor fall with segments per second | ADR 0034: the bound on plain writes lost is unchanged (`--max-unsent-age`), `storage.flush` and `exec-durable` are never delayed. ADR 0009: an entry earlier than the alarm costs one empty wake; one later would miss it, so only a later time may keep its earlier entry, and the sweep that finds it early writes the true one | The alarm index simulation with the new rule; the batched soak's loss bound; row 8 |
| 6 | **Fewer listings at rest.** The intents' fallback listing every 5 minutes instead of 1; `nodes/` listed every 60 s (discovery only) | Row 5: about $3 a month per app | A drain or move whose marker write was lost starts up to 5 minutes late; a node whose hello was lost is seen up to 60 s late. No lease rule | Cluster tests of both delays |
| 7 | **Peer bodies read less often while nothing is held.** A runtime with no hold, no forward in flight and no intent reads peers every 10 periods; anything that needs a verdict reads by key first | Row 2's second step | ADR 0020: a record is judged free only on a read no older than the newest the process has; that read already happens at the decision. Placement and routing see loads up to 30 s old at rest; the first event after rest pays one read. ADR 0046: a runtime with no hold has no tenure to tend, and its own announcements are still written every period for the holders that read them | The lease simulation with the slow schedule; time to first event and to failover from rest, measured |
| 8 | **A longer lease period while nothing is held.** | Row 6: the largest part of one app's floor ($13 of $28) | The heart of ADR 0020: ttl, fence horizon, the renewal budget, every reader's trust, and ADR 0046's choice of a witness from a live body. A runtime would need to shorten its lease before its first hold or its first held byte | **Not designed, and not in `0.17`.** It gets a record of its own only if the tuning pass's numbers ask for row 6's lower value. Until then the documentation states what a longer heartbeat period costs in failover time and saves in requests |
| 9 | **Snapshots tuned for busy and resting actors.** The 64-segment and 8-segment thresholds, also by bytes | Small: a busy actor's objects are rate × retention, not segments per snapshot | None new: a snapshot is the merge, and collection follows it (ADR 0012, ADR 0042). No segment is rewritten or merged in place | Row 11; the restore-time benchmark |
| 10 | **Cursors and watermarks for the passes' listings.** A pass's cursor (the `ended/` cursor, idle expiry's, the idle sweep's) kept in a small object per app and pass, so a restart or a change of collecting node resumes instead of starting over; the idle sweep paged from that cursor instead of listing all of `owners/` every 30 minutes | Grows with the actors an app ever had, not with traffic: 1 LIST per 1,000 keys per pass. Not measured; sized after option 1 | A cursor is a hint, as the ended index is: a lost or stale one costs a repeated page, never a decision. **Not replaceable by an index:** a restore's listing of its actor (the listing is the chain, ADR 0007), the alarm sweep (the index is the listing, and its order is the resume point), the discovery of `nodes/`. One index object per app written at every wake would be a contended write on the hot path: not done | The paged-pass tests of ADR 0054 with a cursor lost, stale and ahead |
| 11 | **Conditional reads** (`If-None-Match`) | Bytes, not requests: a not-modified answer is a billed request on the providers read so far *(to confirm per provider)*. Worth it only for nodes outside the bucket's network | None | The idle harness, bytes column |
| 12 | **Operator hygiene.** The report of row 12; `app delete` in every test run; documentation: an expiry lifecycle rule on a bucket that holds only disposable test apps | The unbounded case 1 | A lifecycle rule on a served prefix deletes a resting actor's only snapshot: documented as **test buckets only** | Documentation; the report's test |
| 13 | **A bucket per app, optional.** | Billing, listing and lifecycle per app | `nodes/` is shared by the prefix today (ADR 0038); credentials per app | Not designed before a user asks |

Negative caching of absent keys by a time limit is not an option: the
absent keys are safety reads, and option 3 removes the reads without
guessing.

## 4. What not to do

- **Shard one app over buckets or prefixes for speed.** Providers
  document limits in the thousands of requests a second per prefix
  (Amazon S3: at least 3,500 writes and 11,000 reads a second per
  partitioned prefix,
  [Best practices design patterns: optimizing Amazon S3 performance](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html),
  read 2026-12-18; other providers not read); the cluster's measured
  peak is 25 PUT/s and 100 GET/s.
- **Pack several actors' history into one object.** An actor's chain is
  read from its own key names, restored from its own listing and
  collected by itself (ADR 0007, ADR 0012); a shared object would make
  every write a contended rewrite.
- **Merge or rewrite segments in place.** ADR 0042 decided against a new
  format; the snapshot does the same work.
- **Lengthen the lease period by default.** Failover time is a product
  promise; a longer period is an operator's informed choice.
- **Use a bucket class whose listings are not in key order.** The alarm
  sweep and transaction order depend on it.
- **Put a lifecycle rule on a served prefix,** or cache "absent" for a
  tombstone or a fence.

## 5. Staging and measurement

**`0.17`, design level: accepted** (formats, floors or protocols; each
proven as its row says, and shipped in whichever release it is ready
for):

1. Option 1, first. Then the model is corrected until row 1 holds.
2. Option 2.
3. Option 3, with its upgrade floor: the one item here that is a format,
   so it ships in a minor version, which is its floor.
4. Option 4 (#669), in two steps. **First:** jobs at once that grow with
   the backlog, no pause while a backlog exists, classes in turn, the
   floor raised once per batch, and fewer reads per removal where a pass
   already holds the answer. **Second, only if the first does not reach
   row 10:** the work shared by every live node. The arithmetic says why
   the first step must also cut the cost of one removal: one collecting
   node running 32 jobs at today's 4 s per removal removes about 28,800
   an hour (**est.**: 32 × 3,600 / 4), under half of row 10's 72,000.
   Whether the second step needs an upgrade floor (an older collector
   beside newer helpers) is decided when it is built.
5. Option 5's alarm-entry rule and the row 12 report (option 12).

Option 5's advice for high-rate classes is documentation and may land at
any time.

**Later, tuning on the finished feature set: listed, not accepted**
(constants and settings, decided from measurements once the features
planned before `1.0` exist): options 6, 7, 9 and 10, option 5's minimum
segment interval and its default, the removal's parallelism limits,
option 11 if nodes outside the bucket's network matter, and whether
option 8 gets a record.

**Measurement.** The routine regression check of each release gains
these rows, from the counter with its `family` label and from listings:

- at rest, 10 minutes after a settle, with one app and with two:
  requests per process and hour by operation and family, and the share
  answered not found (rows 1 to 6);
- under the standard soak: PUTs per acknowledged write, and PUTs by
  family (rows 7 and 8);
- a churn cell (actors created, written once, deleted, at a fixed rate
  above one pass): removals an hour, requests per removal, the backlog
  over time (rows 9 and 10);
- after the soak, one retention window and a pass later: objects per
  actor from a listing, by family (row 11).

A row that moves more than 10 % against the previous release is
reported with the release, as the latency rows are.

## Not verified by this record

- What makes the real cluster at rest ask twice the model (row 1).
- The requests per removal (derived from one hour on one node), and
  where its PUTs and LISTs go.
- The statements marked *(inferred)*, and which write mode each class
  of the soak behind row 8 used.
- Whether each provider bills a not-modified answer, and the per-prefix
  limits.
- The dollar figures after the options: arithmetic on the model, not
  measurements.
- No figure here was measured again on `0.16`: the measured rows are
  `0.15.0`'s, and the removal figures are those reported on #669.
