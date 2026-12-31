# 0009. Alarms in a cluster: an index in the bucket and a sweep

- Status: accepted (implemented 2026-11-03, revised after three rounds of adversarial review the same day; index keys tagged with the owner's generation and a nonce on 2026-11-05, closing a race with deletes that land late; R4, an alarm from before joining listed before the first upload, the same day). Mutation-checked tests cover the sweep delivering an orphaned alarm, sweeps getting past stuck entries, the cursor under an escaped prefix, committed retries, backoff for handlers that reschedule and fail, a fresh backoff per alarm, recording the listed entry, stale-entry cleanup, late deletes after a takeover and after an owner's own reschedule (the alarm still delivered by a node that never ran the actor), the owner's generation in new keys, and legacy entries next to tagged ones. Not covered by tests: listing from `exec-durable`, giving the actor up after a failed listing, the timer's backoff horizon, resuming after the delivery cap, and sharding when nodes disagree; R1 to R4 and the fence are also checked under deterministic simulation (`sim/tests/madsim_alarm_index.rs`): three owners in turns on node leases (`wasmkeep_sim::node`, ADR 0020: holds, fences, releases), state uploads following replication's late-commit rule, requests applied late, deletes timing out and landing later, crashes, with the invariant that a committed alarm's named entry exists checked every 50 ms. Some nodes join with an alarm in their own data. 200 seeds per push; untagged keys, no generation check, no fence, a first upload before its entry, and clearing while the bucket has nothing for the actor are each caught by some seed (the last two with a budget of 2,000 seeds; the empty-bucket case is reached by a fault aimed at a joining node's first upload, and a separate test shows the rules keep every entry under that fault). Cluster tests cover R4 (`an_alarm_from_single_node_data_is_indexed_before_its_first_upload`) and the entry left while the bucket has nothing (`an_entry_for_an_actor_the_bucket_never_had_stays_without_creating_it`). Not modelled there: `exec-durable`'s mid-event index update, deleting an actor, the PUT retry and legacy migration (cluster tests cover those); the node's timer and mailbox deliveries are modelled on the batched hold since 2026-11-19 (see that amendment). One known exception to the invariant as the simulation states it: if recording the new entry in the database fails after its PUT, the event is still replicated naming the previous entry (at another time), while the new, unnamed entry lists the alarm; nothing is lost (that entry is delivered, then removed as unnamed).
- Amended by [ADR 0020](0020-one-lease-per-node.md) (2026-11-07): ownership is a node lease plus an ownership record per actor; where this record says lease, read the actor's hold (`LeaseView`: the hold exists and the node lease is valid). `sim/tests/madsim_alarm_index.rs` runs on node leases since 2026-11-07 (`wasmkeep_sim::node`, holds acting by the server's own rule): over 200 seeds, 1,511 takeovers, 3,993 alarms and the invariant held throughout (2,000 seeds: 15,086 takeovers); every unsafe variant is caught, within 20 seeds. On node leases a takeover during a joining node's first upload needs that node cut off and fenced (its lease keeps renewing while the upload is only slow), so "clearing while the bucket has nothing" is reached by a fault aimed at that upload (delayed at the bucket, the node cut off), under which the rules also hold.
- Amended by [ADR 0022](0022-app-owned-state-and-the-one-time-migration.md) (planned, 0.4.0): the alarm index moves under the app's root, `state/<tenant>/<app>/`.
- Amended 2026-11-14 (0.4.2): a sweep with nothing due waits until the earliest entry it listed is the sweep's, at most six sweep periods (60 s), and a change in the view of the nodes wakes it. See "Amendment of 2026-11-14" at the end.
- Amended by [ADR 0034](0034-batched-plain-writes.md) (proposed 2026-11-15, accepted and shipped in 0.5.0): in a batched class an entry is named at each event but PUT once per segment, before its upload; entries are retired only after that segment's acknowledgement; the fence is judged on the acknowledged head.
- Amended 2026-11-19 (0.7.0): an event's end leaves a delivery in flight for the same time alone, a covered or dropped delivery is delivered again, a local redelivery of a time the hold already ran skips the stale-hint clear, and that clear's DELETEs run off the mailbox. See "Amendment of 2026-11-19" below.
- Amended 2026-11-20 (0.7.0): what `on-alarm` sets or clears is its new alarm, the delivered time included; only an alarm it left untouched is cleared after delivery, and inside `on-alarm` `get-alarm` answers none until the handler touches the alarm. See "Amendment of 2026-11-20" below.
- Amended 2026-12-18: an alarm moved later by less than a window, the sweep period or the overdue age (a lease period plus grace) if that is shorter, keeps its earlier entry; a delivery that finds its alarm not yet due writes the true entry. An entry is never kept later than its alarm. See "Amendment of 2026-12-18" below.
- Amended 2026-12-23: a strict actor no longer waits for the DELETE of the entry an event replaced; it runs behind the actor once the replacing segment is in the bucket, at most 64 at once for an app on a node. See "Amendment of 2026-12-23" below.
- Amended 2026-12-23 (2): a swept entry of an actor with nothing in the bucket no longer writes its ownership record at every try, and is removed once no upload that names it can still land. See "Second amendment of 2026-12-23" below.
- Amended 2026-12-26: an alarm whose actor cannot start waits its pause, one failure counts once, and a deploy or a new secret brings it forward. See "Amendment of 2026-12-26" below.
- Amended 2026-12-31: in a `gated` class an alarm is named before every boundary inside its event, not only at a flush and at the event's end, so a segment that lands while the event still runs never carries an alarm that no entry lists. See "Amendment of 2026-12-31" below.
- Date: 2026-11-03
- Milestone: [M3](../../ROADMAP.md#m3-first-public-release)

## Context

An actor's alarm lives in its own database (`_wasmkeep_alarm`), which
replication carries to the bucket. What makes it *fire* is each node's
in-memory timer, filled from events the node runs and, at startup, from a
scan of its local data directory.

In a cluster that left a gap: no node knew about alarms of actors it had
never run. If the node holding an idle actor with a pending alarm died for
good (or, since clean shutdowns hand actors over, was removed), the alarm
never fired until some request happened to reach the actor. Separately, a
node that was not the owner re-armed the alarm every lease period forever,
and a failing handler's retry schedule lived only in memory, so it reset on
hibernation.

## Decision

The actor's database stays the source of truth. The bucket gets an index of
pending alarms that any node can read cheaply, and every node sweeps it.

1. **Index entries.**
   `alarms/<tenant>/<due ms, 15 digits>/<class>.t/<name as hex>/<generation, 20 digits>-<nonce as hex>`,
   empty objects. Due time
   first and zero-padded, so a listing (S3 lists in key order) yields the
   earliest alarms first; the name as hex, so nothing in the key is escaped
   by the object store (some stores percent-encode or reject characters in keys). The last segment (the tag) is the lease
   generation of the owner that wrote the entry and a nonce that process
   never used before, so every write uses a new key. Entries written before
   tags existed are `alarms/<tenant>/<at>/<class>/<name as hex>`
   ("legacy"); readers accept both. Tagged entries sit in a sibling folder
   (`<class>.t`; class names have no `.`), never under a legacy key: no key
   is both an object and the folder of others, which MinIO cannot hold. The key
   format and the rules below are in `wasmkeep_cluster::alarm_index`, pure
   functions the simulation can share.
2. **The owner keeps the index equal to the committed alarm.** After an
   event, the owner lists the committed alarm *before* replicating the
   event, and removes the entry it listed before *after* replicating it, so
   a crash in between leaves an extra entry, never a missing one. The exact
   entry it listed is recorded in the database (`alarm_indexed` meta:
   `<at>/<tag>`, empty for none; a bare `<at>` is a legacy entry), so the
   next owner, on any node, knows which entry stands for the alarm. An
   unchanged alarm keeps its entry, whichever owner wrote it, and so
   (since the amendment of 2026-12-18) does an alarm moved later by less
   than a sweep period: the entry may then be earlier than the alarm,
   never later; a legacy one is replaced by a tagged one on the next
   event (migration). Only while
   its lease is valid and replication is healthy, so what the database
   names is in the bucket. If the index cannot be brought in line (the
   PUT fails, the recorded entry cannot be read or written, the lease
   lapsed), the node gives the actor up, as for a failed upload, rather
   than replicate an alarm no other node could find. `exec-durable`, which uploads in the middle of an event,
   lists a pending alarm first too, under the generation of the replica it
   uploads with. Three rules make a delete that lands late (an S3 retry, a
   slow network) harmless:
   - **R1. A fresh key for every PUT.** No entry is ever written again
     (except the immediate retry of the same PUT), so no delete sent
     earlier can remove a newer entry.
   - **R2. Delete only what the replicated state no longer names.** The
     entry an event replaced, once that event is replicated; or, when an
     alarm delivered for a time no longer matches the committed alarm, the
     actor's entries at that time other than the one the database names.
     Entries older owners wrote there are named by no state: the owner
     restored the latest, and keys are never reused. "The latest" holds only
     once the owner's own upload ends the history: until then an earlier
     owner's upload that lands late is on no chain anyone built on, so it
     becomes the state after all (a late commit, ADR 0007), and it may name
     an entry about to be removed. So an owner that has uploaded nothing yet
     uploads a one-line change (`owner_fence` meta) before it removes
     entries as stale (found in review): at most one
     extra upload per hold. An owner that found nothing in the bucket for
     the actor, and has uploaded nothing since, removes nothing: an earlier
     owner's first snapshot can name an entry (R4) and still land. (Since the
     second amendment of 2026-12-23 such an entry goes once no such upload can
     be left, an hour later.) It does
     not fence by uploading either: that would create the actor in the
     bucket, empty, and the joining node whose snapshot never landed would
     later restore that empty state over its own data (no sidecar matches,
     so the bucket's version is downloaded and its own file set aside as
     `.replaced`). It retries such an entry after the longest backoff
     (`retry_max`, 5 min; since that amendment by reads alone) rather than on
     every sweep, and releases the
     actor's lease at once: held until the idle timeout, it would route
     client requests to this node, whose first would create the actor
     empty in the same way (as any request reaching another node first
     already can, see [cluster](../cluster.md): start the node with the
     data first).
   - **R3. Never delete an entry with a generation above one's own.** A
     newer owner wrote it (the owner's lease ran out between its check and
     the listing).
   - **R4 (not about deletes). An alarm from before joining is listed before the first
     upload.** A node that ran on its own and joins a cluster uploads each
     actor's database as its first snapshot when the bucket has nothing for
     it. If that database holds an alarm, the node lists it under a fresh
     key and records the entry in the database first, whatever entry that
     already names, so the snapshot names an entry that exists (and only the
     uploads of one hold can name an entry left behind); if it cannot, nothing is uploaded and the alarm
     stays on that node only. (Before 2026-11-05 the snapshot went first:
     a node cut off before the actor's first event ended left an alarm in
     the bucket that no entry listed.)
3. **Retries are committed.** When `on-alarm` fails, whatever alarm the
   handler left due before the retry time (the same one, or one it set for
   now) moves to the retry time (1 s, doubling to 5 min); one it set later,
   or a clear, stands. The failure count is in the database, read before the
   handler runs; setting or clearing an alarm outside a failed run resets
   it. So the backoff survives hibernation and moves, a handler that
   reschedules itself and fails still backs off, and the index lists the
   retry time (or, since the amendment of 2026-12-18, a time less than a
   sweep period before it, which no sweep lists before the retry is
   due): no sweep delivers it early.
4. **Sweep.** Every `alarm_sweep` (10 s; less often when nothing is due,
   amendment of 2026-11-14) each node reads its tenant's index
   up to "now minus a lease period plus grace", stopping at the first entry
   not that overdue. It reads at most 2048 entries and resumes after the
   last one next time, so entries nobody can act on (a class no node serves,
   an actor that cannot start) cannot hold the rest back. The live nodes
   (fresh heartbeats) share the entries by a hash of the address, so a dead
   node's alarms are recovered in parallel; an entry overdue three times
   longer is anyone's. Each node delivers at most 256 per sweep through its
   timer, where a time it already holds earlier, or within the longest
   backoff (a retry), wins. Its own entries go first; anyone's entries the
   walk met keep an eighth of the 256, taken from a random rotation, and
   take what own entries leave; entries the node already has in flight or
   retrying do not count (`plan_sweep`; an earlier walk, first come, first
   served, had every surviving node deliver the same anyone's entries). Delivery is the ordinary alarm event: take the
   actor (restoring it from the bucket), read the committed alarm, run
   `on-alarm` if due. Entries at a time that does not match the committed
   alarm are stale and are removed (R2, R3), after the committed alarm is
   indexed; that costs one LIST of the actor's tagged entries at that time
   (the legacy key is deleted by its exact name). This works without the
   instance too: after a trap, or once `on-alarm` deleted the actor, the
   entry spared is the one the replicated state names (none, after a
   delete). An entry delivered for an actor with no state (no committed
   alarm and no `on-init` recorded: deleted since, or never initialised)
   is removed without running the actor, which would only create it
   again.
5. **A node that cannot run an alarm** because another node owns the actor
   drops it: the owner has it, committed and indexed. If the bucket is
   unreachable it retries after a lease period. (A first version listed the
   alarm in the index instead; the review showed that a stale local copy of
   a deleted actor could then bring the actor back.)

## Consequences

- An alarm whose owner dies fires on another node a lease period plus grace
  after it was due, plus up to one sweep: about 25 s with the defaults
  (since the amendment of 2026-11-14, for an entry the survivors' sweeps
  had listed, or written before the owner left their view; see there for
  the one case that waits up to 75 s).
- One extra PUT per event that changes the alarm (plus a DELETE of the old
  entry); none for events that leave it alone, even under a new lease
  generation, nor (amendment of 2026-12-18) for events that move it later
  within min(sweep period, overdue age) of its entry. A sweep reads only overdue entries.
- An entry left behind (a crash between the PUT and the upload, a PUT that
  landed after it was given up) costs one wake-up when it comes due, then
  is removed. For an actor deleted since, the wake-up restores its empty
  database only to read it; the actor is not run.
- An alarm set by a plain `exec` event is as durable as that event's writes.
- During retries `get-alarm` returns the next attempt's time (outside
  `on-alarm`; inside it, see the amendment of 2026-11-20).
- Single-node servers keep their behaviour, except that retries are now
  committed (and so survive restarts).

## What can still go wrong

- Alarms set before this change, on actors no event reaches, have no entry
  until an event moves them. (Pre-alpha: no such deployments.)
- During a rolling upgrade, nodes still on the old code change alarms
  without updating the index. Nodes from before tags (2026-11-05) skip
  tagged keys when sweeping (and read the whole index each sweep, since
  they never reach a key they parse as not yet due), read a tagged
  `alarm_indexed` as "nothing listed" and add a legacy entry, and keep the
  unfenced late-delete race for legacy keys: roll all nodes forward
  together. Rolling back leaves alarms of idle actors that only have
  tagged entries invisible to the old sweeps until an event reaches the
  actor. Old nodes also never remove tagged entries, and leave a tagged
  `alarm_indexed` in place when they clear an alarm, so each actor that
  had an alarm when the rollback started keeps one tagged entry until the
  cluster rolls forward. While the rollback lasts, old sweeps step over
  the past-due ones on every sweep. After rolling forward, each leftover
  costs one or two wake-ups (within the usual 256 per node per sweep) and
  is then removed, since its generation is lower.
- Entries for classes no node serves stay in the index (a few bytes each);
  sweeps step past them.
- An entry listed by a joining node that died between the PUT and its
  first upload (R4) stays while the bucket has nothing for the actor: a
  wake-up every `retry_max` on the node that delivers it. It resolves when
  that node comes back and uploads the actor (the alarm then fires as
  usual), though that node lists a new entry of its own, and the old one
  goes only on a sweep after the alarm fired; if the node never comes
  back, the entry stays. In the same corner, an alarm whose first snapshot
  lands late can fire up to `retry_max` late. Each failed attempt at a
  first upload (the PUT, recording it, or the snapshot) leaves one more
  such entry, all at the alarm's time, each cleared after it fires.
- Recovery speed: each live node delivers up to 256 alarms per sweep (10 s),
  so a dead node's backlog drains at about 25 alarms per second per live
  node.
- Bounded delays: an entry whose shard falls to a node that does not serve
  its class, or while nodes disagree about who is alive, waits until it is
  three margins overdue (about 45 s with the defaults); an orphaned alarm
  can wait behind a stale registration on the sharded node for up to the
  longest backoff (5 min).

## Alternatives

- **A conditional delete of the observed object version**: the
  object_store version we pin takes only a path for a delete (no
  precondition), and sends it to S3 as a DeleteObjects request.
- **Deleting only after a settle time** longer than any request can be in
  flight: it adds a clock assumption (the skew between any two nodes is
  up to twice the per-node bound), a new table hidden from guest SQL, and
  more code paths than tagged keys.
- **Every node scans every actor's database in the bucket**: one GET per
  actor per sweep; does not scale.
- **The due time in the object body, or last in the key**: a sweep would
  have to read every entry, due or not (the first version did this; the
  review caught it).
- **A per-node list of owned actors**: the dead node cannot hand it over.

## Amendment of 2026-11-14: the sweep waits when nothing is due

An idle node listed its alarm index every 10 s, 0.1 LIST/s per node,
whether the index held anything or not, and on R2 and S3 a LIST costs
what a PUT costs. What a sweep can deliver is known from its own listing:
it stops at the first entry not overdue, and that entry becomes the
sweep's at its due time plus a lease period plus grace.

### The rule

`alarm_index::next_sweep_wait_ms`, used by `sweep_alarms` and by
`sim/tests/madsim_alarm_sweep.rs`:

- After a sweep that listed entries due (delivered or not), stopped at
  its scan cap, resumed after an earlier page (whose skipped entries stay
  due), or failed: the next sweep a period later (`alarm_sweep`, 10 s), as
  before.
- After a sweep with nothing due: when the earliest entry it listed
  becomes the sweep's, but at least a period and at most
  `IDLE_SWEEP_FACTOR` (6) periods later, so 10 to 60 s; 60 s with an
  empty index.
- At once when the node's view of the nodes changes (a node joined,
  left, went stale, was fenced, released, or restarted as a new
  instance), at most one sweep a period: that is when a dead node's
  entries need the sweep. The view is refreshed every heartbeat period
  ([ADR 0020](0020-one-lease-per-node.md), amendment of the same day).

### What still holds

- The index, its keys and R1 to R4 are unchanged; only when a sweep runs
  changed. Sharding, the scan and delivery caps, and anyone's entries are
  unchanged.
- An entry the sweep had listed is delivered at the latest a period after
  it became the sweep's, as before: about 25 s after its due time with
  the defaults. So is an entry of a node that dies, written before the
  survivors saw it leave: its departure wakes their sweep, which lists the
  entry and waits for its turn.

### What got slower, worst case at the defaults

An entry written after a node's last sweep, due before the earliest
entry that sweep listed, whose owner stays alive and in view but never
fires it (a timer lost to a bug, the case the sweep backstops; the
common cases, an owner that died or a class nobody serves, are covered
above and by the backlog rule): found by the next idle sweep, up to 60 s
after the previous one, so up to 75 s after its due time instead of
25 s. An index with entries coming due keeps the sweeps at their due
times: an alarm actor firing every 15 s on a live node costs its peers
about one listing every 15 to 30 s, against one every 10 s before.

### Cost after

Per node: one LIST a minute on an empty index, 0.017 LIST/s from 0.1.
Measured in `tests/cluster/listings.rs`
(`an_idle_node_lists_and_reads_what_its_cadences_say`: 10 sweeps in 120
heartbeat periods with a 200 ms sweep period, the six-period wait).

### Rolling upgrades

A node of 0.4.1 sweeps every 10 s as before; the sweeps of the two
versions share the index as they did, by the same hash.

### Tests

- `sim/tests/madsim_alarm_sweep.rs` spaces its sweeps by the rule, a
  change in the lingering node's view waking them. Its liveness and rate
  checks hold at 200 seeds; a light run (no backlog, agreeing views,
  alarms coming due over 20 s) checks the latency the rule promises,
  each entry delivered within a period (and the drift and the delivery's
  own time) of becoming the sweep's
  (`an_idle_sweep_delivers_each_alarm_within_a_period_of_its_turn`), and
  an idle sweep that always waits its longest, ignoring the earliest
  entry, is caught (`an_idle_sweep_that_ignores_the_earliest_entry_is_caught`).
- `tests/cluster/listings.rs`, `a_view_change_wakes_the_alarm_sweep`: a
  peer's clean stop makes the survivor sweep within five heartbeat
  periods, where the idle wait is twelve; with the wake-up removed the
  test fails.
- `alarm_index::tests::an_idle_sweep_waits_for_the_earliest_entry_within_bounds`.
- The cluster tests of orphaned alarms (`tests/cluster/alarms.rs`) pass
  unchanged.

## Amendment of 2026-11-19: one delivery per alarm round

On a busy actor every round of its alarm was delivered several times. A
large room, its mailbox always busy, ran several stale-hint clears for each
alarm round, each a large share of a second inside the mailbox: most of
the mailbox's time went to them, and its publishes waited behind. The timer re-registered the
committed alarm at the end of every event, even when the delivery it had
already handed to the mailbox was for that time; each event that ended
while the round's delivery waited in the queue queued another. The first
ran the round and moved the alarm on; each of the others found its time no
longer committed and cleared it as a stale hint (section 4: on a batched
hold a flush to the barrier, the fence, a LIST and DELETEs).

### The rule

Pure decisions in `alarm_index`, used by the timer (`alarm.rs`) and by
`sim/tests/support/batched.rs`:

- **An event's end leaves a delivery in flight for the same time alone**
  (`delivery_covers`; the timer's `sync`). The mailbox runs events in
  order, so that delivery runs after the event and reads the alarm it
  committed. A different time (a move while the delivery waits, or a
  clear and a new time) registers as before, and the old delivery's late
  completion or retry changes nothing (its identity no longer matches).
  During an admission backoff nothing is in flight, so a sync registers
  anew as before. Other registrations (the startup scan, restores, the
  backoff after a failure, an alarm moved later by its own delivery) keep
  replacing whatever is there, as `a_new_committed_time_supersedes_pending_and_inflight_retries`
  tests.
- **A covered delivery whose run registered nothing is delivered again**
  (`deliver_again`). Its result and the event's sync reach the timer from
  different tasks, so the run may have ended before the commit, or without
  running `on-alarm` (another owner, a failure); nothing else would arm the
  committed alarm, and a single node has no sweep. A run that ran the
  round and moved or cleared the alarm replaced the registration, so its
  completion changes nothing; one that set the delivered time again
  (amendment of 2026-11-20) left its own commit covered, and is delivered
  again by this rule.
- **A delivery the mailbox dropped is delivered again**, with the
  admission backoff (100 ms doubling to 5 s): the actor failed to start, or
  the event stopped before answering. Before, it was forgotten until the
  actor's next event (which, for the same time, it now covers) or a sweep.
  A delivery that ran, or any delivery while the node shuts down,
  completes as before. At most six drops in a row
  (`MAX_DROPPED_REDELIVERIES`): then the registration is given up and the
  alarm left to the actor's next event (whose sync registers anew: nothing
  is in flight) or the sweep, as before, so an actor that never starts (a
  broken deploy, an unreachable bucket) is not activated every few seconds
  forever, outside the sweep's per-node cap. Counted in
  `wasmkeep_alarm_dropped_deliveries_total`.
- **A local delivery of a time this hold already ran `on-alarm` for skips
  the stale-hint clear** (`stale_clear_skippable`, the latest such time
  and the hold's lease generation). The entry its state named then is
  retired by its exact key once the move is replicated (R2; ADR 0034,
  section 9, on a batched hold), so the LIST would find nothing of this
  hold's. Such a delivery still happens after a legitimate move (the alarm
  cleared and set again while a delivery waits, or a stale delivery that
  ran the committed round while that round's own registration was
  queued). A delivery from the index (the sweep) always clears: the
  entries it lists at that time are named by no state (an earlier owner's,
  or one whose exact-key DELETE failed or was dropped with a failed
  segment), and only it removes them.
- **The stale-hint clear's DELETEs of tagged keys run off the mailbox**,
  as ADR 0034, section 9 allows: the LIST and the choice of entries stay
  serialized with the hold's next event; a DELETE landing late cannot
  remove a newer entry (R1). The legacy key at the hint is no fresh key (a
  node of an older version writes it again for that millisecond), so its
  DELETE stays inside the event, as before: a late one could remove the
  entry such a node wrote since.

### What still holds

- R1 to R4 and the fence are unchanged; clearing fewer stale hints never
  removes an entry a state names. A restorable committed alarm still has
  its entry: nothing here writes or deletes an entry the rules did not
  already choose.
- A batched hold judges R2 only on its acknowledged head: the belt skips a
  clear, it never judges one.
- An entry no state names at a time the actor keeps re-arming is cleared
  as before only by a delivery from the index, which the owner's own sweep
  defers while a registration of the actor is due within the longest
  backoff (section 4). That is unchanged: before, such entries were often
  cleared by the duplicate deliveries this amendment removes. They cost a
  line in each sweep's listing until the actor goes quiet.

### Measuring it

`wasmkeep_alarm_deliveries_total{tenant,app,class,outcome}` counts the
deliveries a mailbox ran: `ran`, `stale`, `duplicate` (a stale hint the
belt skipped) and `deferred`. Stale per ran was well above one on such a
room before; it should be near zero after ([monitoring](../monitoring.md#alarm-deliveries)).

### Tests

- `tests/alarms.rs`,
  `events_that_end_while_a_delivery_is_queued_do_not_queue_more`: an
  alarm comes due behind a busy mailbox and six fetch events; one
  delivery, no stale hint. Before the change it saw stale hints.
- `alarm.rs`: events ending with the in-flight time queue no second
  delivery; a move while a delivery is in flight registers the new time;
  a covered delivery that registered nothing is delivered again, in
  either order of its result and the sync; a dropped delivery is delivered
  again with backoff, not counted as an admission retry, and given up
  after six drops in a row, the alarm then delivered by the next event or
  the sweep; only the sweep
  marks deliveries as from the index. The existing tests keep their
  assertions (`Retry` gained its drop flag).
- `tests/cluster/alarms.rs`,
  `a_stale_legacy_entry_is_deleted_before_the_alarm_event_ends`: with
  alarm-index DELETEs slowed, the legacy key is gone once a request queued
  behind the stale delivery answers.
- `sim/tests/madsim_alarm_index.rs`,
  `batched_deliveries_keep_one_per_round_and_the_index_invariants`: the
  timer and mailbox on ADR 0034's batched hold, with refused, dropped and
  deferred deliveries, results racing the next events' syncs, moves while
  a delivery waits, failed segments and entry PUTs, crashes and cuts, and
  at the end a delivery from the index for every entry left at a time no
  state names. At 200 seeds no second delivery of a round, no committed
  alarm left unarmed once every result is in, no orphan left after the
  final deliveries, and the model's index and replication invariants hold
  throughout. Its uploads fail (segments and entry PUTs) but are not
  stalled, and completions are not delayed across ownerships: the other
  workloads of the model judge those, and their loss bound is stated for
  their event pattern, not this mailbox's. Each rule removed is caught within 200 seeds:
  re-registering the in-flight time (a second delivery runs stale),
  forgetting a covered delivery, forgetting a dropped one (the committed
  alarm unarmed), and the belt skipping deliveries from the index (an
  orphan left).

## Amendment of 2026-11-20: the handler's own alarm

During `on-alarm` the host could not tell "the handler set the alarm to
the delivered time again" from "the handler left it alone". After a
successful run it cleared an alarm still at the delivered time, so a
handler that re-armed for exactly that time (a punctual "continue now",
the next step of a long operation) lost its alarm and stalled until
something else woke the actor. And `get-alarm` inside `on-alarm`
answered the alarm being delivered until the handler set another time,
so an alarm about to be consumed looked like one that would stand, and a
handler that saved `get-alarm` and put it back set the delivered time
again. Guests worked around both: re-arm 1 ms later,
never read `get-alarm` inside `on-alarm`.

### The rule

- **What the handler sets or clears is its new alarm.** A `set-alarm`
  (any time, the delivered time included) or `clear-alarm` during
  `on-alarm` marks the alarm as touched. After a successful run, only an
  untouched alarm still at the delivered time is cleared; a touched one
  stands. Re-armed for the delivered time, the actor runs again at once.
- **`get-alarm` inside `on-alarm`** answers none while the handler has not
  touched the alarm, and then what it set (none after a clear). The alarm
  being delivered is consumed: after a successful run it is gone, so none
  is what the handler's code will see once it returns, and a guest that
  saves `get-alarm` and restores it later restores "no alarm", not the
  delivered time (which would now be kept and loop). The delivered time
  is no longer readable there; a handler that needs it records it when
  it sets the alarm. None is also returned though a failed run is retried:
  the retry is the host's (section 3), not an alarm the handler owns.
- **The mark is a row, not a flag.** `set-alarm` and `clear-alarm` join
  the guest's open transaction, and so does the mark (`alarm_touched` in
  `_wasmkeep_meta`): a set rolled back by the handler, or by the host when
  the handler returns with a transaction open, never happened, and the
  alarm is untouched (an in-memory flag would keep the delivered time and
  redeliver it forever). The host reads and removes the mark after
  `end_event`, in both the success and the failure arms, and removes one
  left behind (a crash right after the handler, or an `exec-durable`
  upload during it that a new owner restores) before the next handler
  runs; if that removal fails, the handler does not run and the alarm is
  retried with backoff (a leftover mark would make an untouched run keep
  the delivered time and run again at once). It is set only by the handler's own calls: not by `on-init`
  running in the same event, nor by later events on the instance.
- **The failure arm is unchanged.** Whatever a failed run left due before
  the retry time, the delivered time set again included, moves to the
  retry time; a later time or a clear stands.

### What still holds

- The alarm row stays in place while the handler runs; only the guest's
  view of it changes. An upload in the middle of the handler still
  carries the delivered alarm, so a crash then still redelivers it.
- A kept same-time alarm composes with the amendment of 2026-11-19: the
  event's end syncs the timer with the time of the delivery in flight,
  which covers it (`delivery_covers`); that delivery's completion then
  delivers it again (`deliver_again`). In the other order the sync finds
  nothing in flight and registers anew. The timer and its rules are
  unchanged. The belt does not apply: the redelivery's time is committed,
  so it has no stale hint.
- The index sees an unchanged time: no PUT, no DELETE, the named entry
  stands. R1 to R4 and the fence are untouched.
- During a rolling upgrade the behaviour follows the node that runs the
  event: a node before 0.7.0 ignores the `alarm_touched` row (it clears
  an alarm still at the delivered time, and answers it from `get-alarm`),
  and a newer node removes a row such a node never wrote before its next
  handler. Guests that must run on both keep re-arming 1 ms later.

### Tests

- `tests/alarms.rs`: a handler that sets the delivered time again is
  delivered again (twice, then stops); `get-alarm` in `on-alarm` answers
  none, then the handler's own new time; an untouched alarm is cleared
  and reads none; set then cleared in `on-alarm` stays cleared; a set
  inside a transaction rolled back, or left open, leaves the alarm
  untouched (cleared, run once); a handler that saves and restores
  `get-alarm` runs once. Before the change only the first failed on its
  outcome (one run, then it stalled); the next four failed only on what
  `get-alarm` answered before the handler touched the alarm (the
  delivered time, none expected). Their alarm outcomes were already
  right, and they guard them. A mark that cannot be removed before the
  handler keeps the handler from running
  (`a_touch_mark_that_cannot_be_removed_keeps_the_handler_from_running`,
  the mark's removals failed by fault injection; before, a third run
  followed at once). The restore test passed before; it fails (the actor runs
  again) when an untouched `get-alarm` answers the delivered time, and
  the open-transaction case fails when the mark is read before
  `end_event` (both checked by mutation).
- `sim/tests/madsim_alarm_index.rs`: the delivery model's round now also
  sets the delivered time again (one round in eight), and a committed
  alarm a round left must be armed once every result is in. At 200 seeds
  no violation; a completion that forgets a delivery covered by its own
  round's re-arm is caught (`forgetting_a_delivery_that_rearmed_its_own_time_is_caught`).

## Amendment of 2026-12-18: an alarm moved a little later keeps its entry

An entry's key carries its due time, so every new time was a new entry:
a PUT before the event's upload and a DELETE of the replaced entry after
it. An actor that re-arms at every event, as a room does at each round
(its next round a little later than the last), paid both for every
upload: two PUTs and a DELETE per segment where one PUT would do, and
the entry PUT is on the event's path in a strict class (ADR 0034,
section 1) and on the segment's upload task in a batched one (ADR 0034,
section 9). This is the entry rule of option 5 of
[ADR 0056](0056-storage-efficiency.md) (row 8: alarm-entry PUTs at most
a tenth of segment PUTs).

### The rule

- **An alarm moved later by less than the window keeps its entry.** At an
  event's end the committed alarm `at` keeps the entry the database names,
  due at `e`, when `e <= at < e + window` and the entry is tagged
  (`alarm_index::keeps_entry`). Nothing is written to the index; the
  database still names `e`'s entry, and the event replicates as any
  event does. An alarm moved earlier, moved later by the window or more,
  or cleared, is published as before, and the window is measured from the
  entry's time, not from the previous alarm: an actor that re-arms a
  little later at every event writes a new entry once per window, however
  small its steps.
- **The window** is min(sweep period, overdue age): the sweep period, at
  most the age at which a sweep lists an entry (a lease period plus
  grace); 10 s at the defaults (a 15 s overdue age),
  `alarm_index::keep_window_ms`. With it at most that
  age, an owner that keeps re-arming moves its entry before any sweep
  lists the one it kept, and an owner that stops re-arming fires its
  alarm from its own timer before then.
- **A delivery that finds its alarm not due writes the true entry.** The
  alarm event that reads a committed alarm later than now publishes it
  with no window: a fresh entry at the alarm's own time, recorded,
  replicated, and the stale-hint clear then removes the earlier entry,
  which no state names any more (R2). So a kept entry costs at most one
  delivery that runs nothing, then a PUT and a DELETE. Such a delivery
  comes for the kept entry's time in several ways: on the owner's own
  node, a delivery its timer handed to the mailbox for the entry's time
  runs after an event ahead of it moved the alarm a little later (and
  kept the entry); a hand-off to a peer, or a retry after the bucket was
  unreachable, carries the entry's time; a sweep on a node whose clock
  runs ahead lists it (up to the lease's skew bound). Not after the
  owner's death alone: with the window at most the overdue age, a sweep
  lists a kept entry only once its alarm is due on the sweeping node's
  clock, and the survivors then deliver the alarm itself. The cost is
  bounded either way; safety does not depend on any of these.
- **Only an earlier entry may be kept.** The window is a bound on cost;
  the safety rule is that the entry the state names is due no later than
  its alarm. An entry later than the alarm would let a sweep deliver the
  alarm late (by up to the window) after its owner dies, so a move
  earlier is always published.
- Mid-event uploads (`exec-durable`, `storage.flush`) use the same
  window: an upload in the middle of an event keeps an entry its alarm is
  a little later than, as the event's end does. (With the exact rule
  there, a durable write in an event that leaves a kept alarm alone
  would put a new entry and delete the old inside the guest's call.)

### What still holds

- R1 to R4 and the fence are unchanged: a kept entry is one the state
  already names, so nothing new is written or deleted for it. In a
  batched class, keeping the entry is the same as an unchanged time: the
  segment carries no new entry and retires nothing (ADR 0034, section 9).
- An orphaned alarm is still found: the entry its state names lists it
  at or before its time, so the survivors' sweeps reach it no later than
  before, and up to a window earlier; the delivery then runs the alarm if
  it is due, or writes the true entry if not.
- A failed handler's retry (section 3) moves the alarm later by the
  backoff. Within the window it keeps the entry it had; the retry then
  fires from the owner's timer before any sweep lists that entry.
- No format changes and no new key. During a rolling upgrade a node
  without the rule reads a state whose entry is earlier than its alarm as
  an alarm that differs from its entry, and publishes a new entry at the
  next event or delivery (its exact rule): it costs the PUT and DELETE
  this amendment saves, nothing more. Rolling back the same way.

### Measured

A cluster test (`tests/cluster/alarms.rs`,
`a_round_that_rearms_a_little_later_keeps_its_entry`) counts the
writes of one actor re-arming 60 s ahead at each of 20 events, 50 ms
apart, after its first event, on one node with the default sweep period
and a 10 s lease: segment PUTs, entry PUTs and entry DELETEs. Strict and
batched both made one segment PUT per event and no entry PUT or DELETE.
With the window forced to 0 (the rule off, by a change made for that
run only) each event also made one entry PUT and one DELETE: two PUTs
and a DELETE per segment, as before. In a room the actor that re-arms
at every round is its pusher (ADR 0040, section 13), whose round sets
the next alarm through plain events with no durable write, so the rule
applies to it.

### Tests

- `wasmkeep_cluster::alarm_index`: the rule's boundaries (the same time,
  just inside and at the window, earlier, legacy, a window of 0,
  overflow), and that a window of 0 is the exact rule.
- `tests/cluster/alarms.rs`: besides the count above, an alarm moved a
  little later keeps its earlier entry, its owner is cut off, and the
  other node's sweep delivers it once and leaves no entry
  (`a_kept_earlier_entry_still_brings_the_alarm_to_another_node`).
- `sim/tests/madsim_alarm_index.rs`: the strict model applies the rule
  (a window of 1.5 s between due times 1 s apart) and writes the true
  entry when a delivery comes at a kept entry's time. The invariant now
  reads: the entry the state names exists and is due no later than the
  alarm and less than a window before it. Over 200 seeds 1,244 alarm
  moves kept their entry and 269 early deliveries wrote the true one
  (both counted, and required), with no violation; the variant that keeps an entry when the
  alarm moves earlier (`keeping_an_entry_later_than_its_alarm_is_caught`)
  is caught. The split model of ADR 0034 separates the committed alarm's
  time from the entry the state names and checks the same invariant on
  every restorable state; it keeps entries too (required), and the same
  variant is caught there, batched and strict
  (`batched_keeping_an_entry_later_than_its_alarm_is_caught`). With a
  window of 0 the strict model keeps nothing and still holds. Three
  directed scenarios of the split model (a failed entry PUT, R3 after a
  takeover, a clear judged on an old acknowledged entry) now move the
  alarm two steps instead of one, since one step keeps the entry and
  their mutants were no longer reached; and the delivery model's last
  sweep, meeting an entry at the committed time while the state names one
  kept earlier, first writes the true entry, as the server's delivery
  does. Every earlier mutant of both models is still caught.

## Amendment of 2026-12-23: the replaced entry goes behind the actor

An event that replaces its alarm's entry makes three requests one after the
other after its answer in a strict class: the new entry's PUT, the segment's,
then the DELETE of the entry it replaced. The next event waited for all
three, and so did the caller of an `exec-durable` or a `flush` that carried a
new alarm. A batched class has not waited for the DELETE since ADR 0034,
section 9: it runs on the segment's upload task.

- **The DELETE is decided where it was, and sent behind the actor.** The
  conditions are read on the actor's path as before: the segment that no
  longer names the entry is in the bucket (R2; its PUT acknowledged, or in a
  tenure with a witness, ADR 0046, an empty backlog), and the entry is no
  newer owner's (R3). An upload is acknowledged only while the hold may still
  act, so a lapsed lease sends no DELETE; one that lapses after that changes
  nothing (R1). Then the actor goes on. At an event's end, in `exec-durable`
  and in `flush`; the DELETEs of the stale-hint clear go the same way now,
  within the same bound.
- **A late DELETE is nothing new.** No actor writes a tagged key again (R1),
  so it can remove no entry but the one it was sent for, however late it
  lands and whoever owns the actor by then; a request that timed out could
  already land late. The stale-hint clear has sent its DELETEs this way since
  the amendment of 2026-11-19. The sweep relies on no order either: it lists
  what is due and delivers it, and an entry whose DELETE is under way costs at
  most a delivery that finds nothing to run.
- **Still waited for:** a legacy key, which a node of an older version may
  write again; the entry of an actor being deleted; and the one a delivery
  replaces with the true entry, since a clear that lists that time follows.
- **Bounded.** At most 64 such DELETEs of an app are under way on a node. Past that an
  actor waits for its own, as before: a bucket that answers none slows the
  actors down instead of piling requests up.
- **No DELETE outlives the node's lease** (2026-12-24). An in-place restore of
  the whole app does write a tagged key again: the entry that the archived
  database names. It waits 40 s after the nodes' leases for what they sent; but
  the bucket's client sends a DELETE again after each error, for up to three
  minutes, and a process that serves other apps goes on after this one's stop.
  So the client's work is dropped the moment the lease that the actor was held
  in is not valid, which a stop makes it before it writes `released`; an entry
  not yet deleted then stays, also if the node has a new lease by then. The same holds for
  a collection's DELETEs ([ADR 0012](0012-bucket-garbage-collection.md)), whose keys
  such a restore writes again too. The restore lists each alarm under a key of
  its own as well ([ADR 0033](0033-data-access-export-and-online-backup.md),
  section 5).
- **What a stop leaves.** A clean stop waits for the DELETEs under way, within
  its limit. A process that is killed drops them, as it did a batched class's.
  Each leaves an entry no state names. It costs one wake-up when it comes due,
  and until then idle expiry spares its actor, as any actor with an entry: an
  alarm set a year out, then cleared just before the kill, keeps an actor that
  should have expired for that year.

Checked by cluster tests (`an_actor_does_not_wait_for_its_replaced_alarm_entry_to_go`,
`a_replaced_alarm_entry_stays_until_its_segment_is_in_the_bucket`,
`a_bucket_that_answers_no_delete_slows_actors_down_past_a_bound`), by the
request ledger (an event queued behind one that sets its alarm again waits for
two requests, not three), and by `sim/tests/madsim_alarm_index.rs`, whose
owners now send this DELETE behind their back too: the invariant that a
committed alarm's named entry exists is checked every 50 ms as before.

## Second amendment of 2026-12-23: an entry with nothing left behind it

An entry can outlive its actor: a node killed between an upload and its DELETE
leaves one, and the actor is then deleted and its record and history removed
([ADR 0054](0054-ownership-records-that-are-removed.md)). When it came due it
was delivered: the actor acquired, nothing found in the bucket, and the entry
kept, since nothing told it from the entry of a first upload still on its way.
It was tried again after the longest backoff, five minutes, for ever, and each
try wrote the ownership record, which so never grew old enough to be removed.

- **What tells them apart is time.** Only an upload of the entry's own hold can
  still make a state that names it: any other hold that finds the bucket empty
  lists its alarm under a fresh key before its first upload (R4). A record that
  names nobody, at the entry's generation or above, was written after that
  hold's lease ended. **That is not the end of its uploads.** The lease is asked
  before an attempt, not during it, and the bucket's client sends one again
  after an error by itself. All of them end within 20 s and a second per
  megabyte of the upload's start: 17.4 minutes for the largest database (1 GiB),
  and the last request may land 30 s later. So a node waits **an hour**, which
  is below the two hours an ended actor's record is kept at least: the removal
  of the record would otherwise start the count again. A test holds the three
  in order.
- **It assumes that the uploading process keeps running.** One frozen for more
  than an hour in the middle of a first upload can send it again as it wakes:
  its state then names an entry that is gone, and the alarm waits for the
  actor's next event. The lease check that every DELETE has since 2026-12-24,
  asked each time the request goes on (`NodeValidity::while_valid`), would end
  such an upload too. It is not there yet: an upload cut that way may have
  landed, so it must read as "outcome unknown", never as refused, in every
  caller of `put_bounded`, with a test of its own. The removal of ownership records rests on the same
  assumption ([ADR 0054](0054-ownership-records-that-are-removed.md)).
- **The hour is this node's own:** from when it first saw that version of the
  record, never from the bucket's date, which another clock wrote in whole
  seconds. A node started since begins again.
- **A swept delivery reads before it acquires.** The record names nobody, points
  at no witness and names no position in a history, the bucket has no history of
  the actor and this node has no database of it: then nothing is acquired or
  written. The entries due then, of generations up to the
  record's, are removed after the hour; until then they are tried again after
  the longest backoff. Anything else is delivered as before, a read that fails
  included. A node whose own lease is not valid removes nothing. Nor does one
  beside a whole-app restore or delete under way: that is asked
  for before the history is listed, since a restore may put the index back
  first, and once more before the first DELETE.
- **A bounded share at a time.** Each first upload that failed may have left an
  entry, so an actor can have many for one time. A delivery lists and removes 32
  at most, within 10 s, and the next sweep delivers what is left: it holds one of
  the node's delivery slots, and the actor's mailbox, meanwhile. The same share
  bounds the entries an ordinary delivery clears.
- **An absent record is delivered as before, once.** That writes one, and the
  next try ends as above; the record goes later, as ADR 0054 says.
- **A legacy entry has no generation:** it stays, tried again after the longest
  backoff, now without a write.
- **What it costs:** one GET for each alarm a sweep delivers. A LIST of one page
  too if the record names nobody and no position; a record without a recorded
  head names none, so it gets the LIST. For a leftover, two GETs (routing's
  is the other) and a LIST every five minutes for an hour, on each live node:
  an entry overdue for long is tried by all of them.

Checked by cluster tests: the leftover of an erased actor
(`a_leftover_entry_of_an_erased_actor_goes_with_one_write_of_its_record`), the
wait (`an_entry_stays_while_a_first_upload_may_still_land`,
`an_alarm_whose_first_upload_lands_after_several_tries_fires`), and each doubt
that protects an alarm: a history
(`a_sleeping_actors_alarm_fires_though_its_record_names_nobody`), a local
database (`a_swept_entry_takes_an_actor_whose_data_only_this_node_has`) and a
witness (`an_entry_stays_while_a_witness_may_hold_what_the_bucket_lacks`). And by
`sim/tests/madsim_alarm_index.rs`, where a first upload is applied up to 12 s
after its hold ended, twice what one request lives: removing at once is caught,
and so is waiting for one request's life.

## Amendment of 2026-12-25: the start's scan gives way to events

A node that starts reads the alarm of every actor database it has, then arms them all. It
serves meanwhile. An event that ended between the read of its actor and the arming had its
alarm replaced by the stored one: an earlier alarm waited until the old time, or until the
actor's next event. In a cluster the sweep of the bucket's index found it when it was due;
a single node has none. The timer now notes which actors an event told it of while the scan
runs, and the scan arms only the others. So it does not wake an actor either whose alarm
was cleared, or that was deleted, meanwhile.

## Amendment of 2026-12-26: an alarm whose actor cannot start

An alarm that comes due for an actor whose `on-init` fails is tried again by this node's timer alone, after 1 s,
doubling up to 5 minutes: the handler did not run, so nothing is committed. Two things were wrong.

**The pause was not kept.** The failed `on-init` is an event, and an event's end tells the timer of the committed
alarm, which is due. The retry was registered only after that event was replicated; the timer mostly fired in
between. Each such delivery failed in the same way and counted, so the node tried without a pause (63,608 times in
about 3 s, with 0.20.1 on a local bucket) until one registration won, by then with the longest pause. Now the event
of a failed start does not register an alarm that is being delivered; its retry follows. If a request or a message
finds the actor broken while its alarm waits, the pause stands, as under a sweep.

**A mended class did not help.** After the deploy that mends the class the alarm still waited for the rest of its
pause: 268 s in the same run. The timer now marks what waits because it could not run, and a deploy makes it due
within a second, spread by actor. The timer learns of the deploy under the class lock, before an event takes a new
class; a failure that is reported later, by an event which began on the classes before, finds the deploy recorded and
is due soon as well. Every deploy does this, whichever class it changed. The count of failures stays, so what is
still broken costs one more try and then has its long pause again: many broken actors in an app that is deployed often
do not fill the 256 deliveries that a node has under way at once, which healthy alarms share. A delivery that goes
well ends the count.

New secrets do the same, for an `on-init` that failed without one, and for a class whose required value is missing
(ADR 0016), which is not run and waited 5 minutes. They have no sequence in the timer: a delivery that is failing in
the very moment they arrive waits its pause.

A handler that ran and failed is not concerned: its retry is the committed alarm (R4 and the index see it), and a
deploy does not move it.

Tests: `cluster/alarms.rs` (`an_alarm_of_an_actor_that_cannot_start_waits_its_pause`,
`a_deploy_that_mends_a_class_delivers_its_waiting_alarms_soon`,
`a_new_secret_delivers_the_alarms_that_waited_for_it`), and the timer's own.

## Amendment of 2026-12-31: an alarm that is durable before its event ends

The index exists so that an alarm in the bucket's state can be fired by a node that never ran the actor. That must
hold for every state that can be restored, and an event can make one before it ends: with `exec-durable` or
`flush`, and in a `gated` class ([ADR 0067](0067-answers-held-until-their-write-is-durable.md)) where the guest
sets its answer and at each commit after that. If the node dies before the event's end, the alarm is in the bucket
and only its entry lets another node fire it.

A `strict` class lists the alarm before the upload of `exec-durable` and of `flush`, and a `batched` class names it
before the boundary of its flush (ADR 0034, section 9). The boundaries that a gated hold marks by itself did not:
they read the entry that the database named, which was the one of the event before. A gated event that set an alarm
and answered early had its answer leave on a segment whose state held the alarm and named no entry for it. With the
node gone before the event's end, no sweep found the alarm, and it waited for the actor's next event. `gated` was
not in a release yet.

### The rule

Before a boundary is marked inside an event of a batched or gated hold, the committed alarm is compared with the
entry the database names, by the rule of the event's end and with the same window. If a new entry is needed, it is
named and recorded in the database first. The order that must hold, for every boundary:

1. the guest's commit (the alarm is in the local database);
2. the entry is named, under this hold's generation and a fresh nonce, and recorded in `alarm_indexed`: a local
   commit, and no request;
3. the boundary is marked, and the entry that the database names is read with it;
4. the upload task PUTs that entry, and only when the PUT has returned, the segment that ends at the boundary;
5. the segment is acknowledged: the gate opens to the boundary, a flush returns, and the entry that the
   acknowledged head named before is removed.

If step 2 fails, or the alarm or its entry cannot be read, replication stops before the boundary is marked: nothing
of the event is uploaded, and the actor is restored from the bucket.

### What still holds

- **No request more.** An event that leaves its alarm where its entry says reads two rows of its own database at
  such a boundary and writes nothing. One that moves it names an entry where the event's end would have, and the
  end then finds it named.
- **The event fails after the boundary.** The alarm was committed before the boundary and is in the bucket; its
  entry stays, and the alarm fires. The end of a trapped event names what is committed then, as before.
- **Set, made durable, then moved or cleared in the same event.** The end names the new entry, or none. The
  segment of the end removes the earlier entry once it is acknowledged, never before (ADR 0034, section 9).
- **The hold is lost between the entry and its segment.** The bucket has an entry and no state that names it: one
  delivery, which finds it unnamed and removes it. If the bucket has nothing at all for the actor, the entry stays
  until no upload that names it can still land (second amendment of 2026-12-23).
- **A request repeated by the bucket client.** Each entry has a key of its own (R1), under the generation of the
  hold that named it (R3). A PUT that lands late makes an entry that no state names, removed at its delivery. A
  DELETE that lands late removes a key that no later state can name.
- **`strict` and `peer-held`** are not touched: their mid-event uploads list the alarm in the bucket before the
  write goes anywhere, a witness included.

### Tests

`cluster/alarm_early.rs`: the alarm, the durable boundary, and the node cut off while the event still runs, in
each of `strict`, `batched` and `gated`, with `exec-durable` and with `flush`; under `gated` also with an answer
set early. Nobody calls the actor, and the other node fires the alarm. The two gated cases failed before the
change ("no node took the actor for its alarm in 10 s: the bucket's index lists []"). Also: an event that traps
after the boundary keeps its alarm listed, and an alarm cleared after the boundary leaves no entry.
`sim/tests/madsim_alarm_index.rs`: `batched_marking_a_boundary_before_naming_its_alarm_is_caught`.

A failure of step 2 at a gated boundary: `a_failed_entry_record_at_a_gated_boundary_ships_no_unlisted_alarm`.

Not covered by a test: `peer-held`.
