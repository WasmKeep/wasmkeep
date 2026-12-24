# 0012. Garbage collection of actor history in the bucket

- Status: accepted and implemented (2026-11-05: all five steps of the plan below;
  the open questions are decided below). Revised after an
  adversarial review of the design and one of each code step.
- Amended by [ADR 0020](0020-one-lease-per-node.md) (2026-11-07): node
  leases, ownership records and the `leases/` markers are lease state,
  never collected (see "Not collected here").
- Amended by [ADR 0022](0022-app-owned-state-and-the-one-time-migration.md) (planned, 0.4.0): history collection walks the app's root, `state/<tenant>/<app>/`.
- Amended by [ADR 0042](0042-compacting-an-idle-actors-history.md)
  (2026-11-24, shipped in 0.8.0): an idle actor's history is compacted
  one retention window after it hibernates (decision 3, amended below).
- Date: 2026-11-05
- Milestone: [M3](../../ROADMAP.md#m3-first-public-release)

## Context

Every write an actor commits in a cluster becomes one object in the bucket
(a segment), and every 64 segments the owner adds a snapshot
([ADR 0007](0007-replication-protocol.md)). Nothing is ever deleted: not
old segments, not snapshots no restore will start from, not stale uploads
that landed after their writer's lease ran out, and not a deleted actor's
history (a delete only adds a segment resetting the database).

Periodic snapshots bound what a restore *replays* (fewer than 64 segments),
but not what it *lists*: restore lists the whole prefix, twice when there
are segments to download (once since 2026-11-07, ADR 0007). Measured in
memory ([benchmarks](../benchmarks.md#restore-against-history-length)),
a restore at 10,000 writes takes 6.1 ms against 2.6 ms at 1,000
while replaying fewer segments; against S3 or R2, which page listings by
1,000 keys, each listing of 10,158 objects is 11 requests. Storage grows
the same way, and "deleting an actor" does not erase its data.

ADR 0007 already states the intent: garbage collection deletes segments and
snapshots not needed to restore the current head, after a retention
window, never on the write path. This ADR decides how, so that it stays
safe under the faults ADR 0007 tolerates: uploads that land after their
writer's lease ran out, a new owner that has not uploaded yet, and deletes
that land late.

Two facts of the current code shape the rule:

- **The planner picks the head from segments first.** The head is the
  newest segment of the highest generation; a snapshot is the head only
  when the prefix has no segment at all (`plan_restore`). Walking back from
  the head, restore stops at the first snapshot on the way.
- **A periodic snapshot sits at the head's position.** It is taken after an
  event, every 64 segments (the code counts segments only; ADR 0007's "or
  64 MB" is not implemented), of the database at the current head
  `P = (generation, txid)`, and stored as `snapshot/<txid>-<generation>`:
  the same position as the segment that is the head (at 64 segments since
  the last snapshot the head is always a segment). Its generation is the
  owner's only if the owner has uploaded a segment since restoring: a
  restored replica starts its count at the number of segments after the
  snapshot its plan started from (`since_snapshot = plan.segments.len()`),
  so after restoring 64 or more such segments the next event takes a
  snapshot even if it wrote nothing, at the previous owner's head.

## Decision

### The rule

An owner with lease generation `h` collects an actor's history only:

1. after a periodic snapshot `S` at position `P = (h, t)` that this owner
   uploaded and that was **created and acknowledged** by this call: the
   `put` returned success while the lease was valid (ADR 0007's rule), not
   `Exists`, not `Late`;
2. with `S`'s generation equal to `h` (the snapshot is at a segment this
   owner wrote, never at the previous owner's head);
3. while its lease is valid, checked again before each batch of deletes; a
   batch under way, which the bucket's client may send again, is given up as
   the lease ends (since 2026-12-24).

Condition 2 is what makes the rule safe; condition 1 keeps it simple.
Without condition 2 a restore can break (found by the review): `m`'s
upload of `(m, x)` is held; `j` (with `m < j < h`) restores to
`(m, x-1)`, uploads `(j, x)` on top of it (also held), and its lease runs
out; `(m, x)` lands; `h` restores to `(m, x)` and, having restored 64
segments, snapshots there without writing anything. Collecting from that
snapshot would delete `(m, x-1)`, and when `j`'s upload lands it is the
head (its generation is higher than `m`'s), a legal late commit, whose
parent is gone. With condition 2, `S` is at a segment `h` wrote, after
which only uploads built on `h`'s chain can become the head. Condition 1
is not needed for data: a snapshot that landed late is still the right
database at `P`, and `P` itself was acknowledged; at worst an owner that
listed before it landed fails a download and retries. It is kept because
`Exists` and `Late` are rare and refusing them costs nothing.

It then deletes, under the actor's prefix, every object that is:

- a segment or snapshot with txid below `t`, of any generation; or
- a segment or snapshot of a generation below `h`, at any txid;

except `S` itself and **the segment at `P`**. Everything else is kept:
`S`, the segment at `P`, and this owner's segments after `t`.

The rule is a pure function of key names and the owner's generation and
snapshot (`wasmkeep_cluster::replication::collectable`, next to
`plan_restore`), so the simulation runs the same code as the server.

### Why it is safe

The invariant: after any collection, and whatever lands late, the restore
plan of the prefix still exists (`plan_restore` never returns `Missing`)
and still contains every acknowledged write (ADR 0007).

- **The chain a later owner restores is never touched.** `S` and the
  segment at `P` were acknowledged, so they were in the bucket before any
  later generation `k` could acquire, and `k` lists after acquiring. Its
  head is `h`'s newest segment (or its own, built on it); walking back it
  reaches `P`, where `S` is, and stops. Every object on that walk has
  generation `h` and txid `t` or above (or is `k`'s own): none is
  collectable. So a delete of `h`'s that lands late, after `k` restored,
  removes nothing `k` built on.
- **Late uploads of earlier generations cannot become the head.** A
  segment of generation `m < h` landing after the collection loses to the
  segment at `P` (and anything after it), which has the higher generation.
  This is why `P` is kept: with only `S` left, the prefix would have no
  segment of generation `h`, and a late segment of `m` would become the
  head, with its parent collected (`Missing`). A late snapshot of `m` is
  never a head while any segment exists, and is off the chain.
- **No fence is needed.** ADR 0009's fence exists because a new owner that
  has uploaded nothing cannot tell whether an earlier owner's late upload
  will become the state. Here collection only follows this owner's own
  acknowledged upload (`S`, at a segment it wrote), after which no upload
  of a lower generation can be the state.
- **Late uploads of this owner's own** (an upload cut by the event's wall
  clock, landing later) are at txid above `t`, generation `h`: kept.

### Deleted actors

A delete ships a reset segment at `(h, r)` and nothing else, so it would
never trigger a collection. After an acknowledged reset, the owner uploads
a snapshot at `(h, r)` (the empty database) and collects **without the
retention window**: erasing the actor's data is the point of the delete,
and an actor that was deleted gets no later pass. What remains is the
reset segment and that snapshot, two small objects, which keep the actor
known to exist (`exists_in_bucket`, access mode `existing`) and restore to
the empty database. The actor's lease object stays too (a few bytes; not
collected by this ADR). (The doc comment of `exists_in_bucket` says a
delete leaves an empty snapshot; it leaves a reset segment, corrected with
the server step.)

### When it runs

- One collection pass per actor, in the background, after a periodic or
  delete snapshot that qualifies under the rule: never inside an event,
  never delaying an acknowledgement. At most one pass per actor at a time:
  a pass requested while one runs (a periodic snapshot, then the delete in
  the same event) runs after it, never skipped. A pass in flight when the
  actor is given up stops before its next batch.
- A pass lists the prefix once, computes the collectable keys (a pure
  function of key names, `collectable`), and deletes them in batches
  (`delete_stream`, a bulk request on S3), checking the lease before each
  batch. Objects younger than the retention window (their `last_modified`
  in the listing) are kept for a later pass (except after a delete).
- Cost: one listing per 64 writes, and one delete per object ever written
  (once). A listing covers the whole prefix, about one retention window of
  writes for a busy actor, so passes do not queue up: while one runs, a
  single request waits, replaced by any newer one (its snapshot is newer,
  so it collects at least as much). After a delete, a failed pass is
  retried a few times while the node holds the actor. (From the review of
  step 3.) Failures are logged and counted; the next qualifying snapshot
  tries again.

### Deploy artifacts (if in scope, see open questions)

`apps/<tenant>/<app>/<version>/` holds each deployed version's components
and manifest, linked by `previous`. Keep the current version and the
versions its manifest chain reaches within `N` steps (rollback walks that
chain), delete older versions after the retention window. Nodes load only
the version `current` names, so a node that has not caught up yet is not
affected. Run by `wasmkeep deploy` after it replaced `current`, not by
nodes.

### Not collected here

Heartbeats of retired nodes (`nodes/<id>`), leases of deleted actors, and
alarm index entries (ADR 0009 removes those itself) are small and bounded
by the number of nodes and actors; they are left for later.

Amended by [ADR 0020](0020-one-lease-per-node.md) (2026-11-07): node
leases (`nodes/<id>`, format 3), ownership records (`owners/...`) and the
markers that replace per-actor leases (`leases/...`, `wasmkeep-lease 2`)
are lease state, never collected. A record may name a node long after it
stopped, and only that node's object, fenced or released, frees it; a
marker is what keeps a binary from before ADR 0020 from taking the actor.
`wasmkeep cluster forget` removes only a retired node's heartbeat in the
format from before node leases.

Amended (2026-12-09): "bounded by the number of nodes and actors" is
not true of three kinds of object, which nothing collects today. They
are accepted for now and listed here so an operator can size them;
the operator's view is in
[cluster operations](../cluster-operations.md#what-the-bucket-keeps-for-good).

- **Ended and deleted actors.** A delete (`delete-self`, `actor delete`,
  idle expiry; ADR 0028) erases the history before its reset but keeps
  the reset segment, its snapshot and the ownership record, for good:
  the record's generation must never go down, and the reset is what a
  later restore finds. That is three objects per address that ever
  ended, so they grow with the number of distinct addresses ever used,
  not with the live actors: an app that ends 10,000 short-lived actors
  a day adds about 30,000 objects a day. Every ownership record is also
  read by the scans that list `owners/` (the removal of released node
  leases, idle expiry, and the sweep that recovers idle passes, ADR
  0042). Only `app delete` removes them. A possible later rule: after
  an age, keep the record alone, carrying the generation.
- **Deploy versions outside the lineage.** Version collection (step 4)
  follows only the current version's `previous` chain. A version a
  rollback stepped back from (`rollback` points `current` at the
  previous version again), a directory a failed deploy left, and every
  ancestor behind a manifest that is present but unreadable stay, with
  their Wasm components and assets, until `app delete`. A possible later
  rule: collect version directories that are neither in the lineage nor
  younger than the retention window.
- **Fenced and stale node leases.** The live nodes remove only released
  node leases (ADR 0020, amendment of 2026-11-27); a lease left by a
  node that crashed, and one fenced by `cluster fence`, `cluster upgrade
  finalize`, stays at `nodes/<id>`, and `cluster forget`
  refuses it too. One object per node id that ever stopped uncleanly:
  a cluster whose node ids are reused keeps a handful, one that picks a
  new id at each start adds one per crash, and every reader of `nodes/`
  (heartbeats, the removal rounds) lists them all.

Amended (2026-12-11, #483): deploy versions outside the lineage are now
collected by a second rule of step 4, in the same pass. It deletes only
a directory that can never be current again, so it does not rest on
timing. A version id hashes its manifest with its `previous`, and a
deploy writes, or finds written (`put_once`) and adopts, only the
version whose `previous` is the `current` it read; `current` moves only
to a child of `current` (a deploy) or to the `previous` of `current`
whose manifest reads (a rollback). So a directory can become current
again only if its `previous` can. The pass takes the closure over what
the bucket holds: every version of the lineage may be current again;
so may every directory whose `previous` cannot be told (no manifest, as
a deploy still uploading or one that failed before its manifest, one
that cannot be read, no `previous`, anything but objects directly under
it), and every directory whose `previous` may be, until nothing
changes. Every other directory named like a generated version id (16
lowercase hex digits) goes, manifest first, once every object in it is
older than the retention window. Its `previous` is neither in the
lineage nor such a directory: gone (removed by the lineage rule, oldest
first, so behind a link `current` can never cross back over, or by
this rule) or itself collected; by induction down that chain it cannot
become current, so no deploy can produce the collected id while the
pass deletes it, nor after. Nothing outside the lineage goes while the
lineage is not known to its end (a manifest in it present but
unreadable, a `previous` that is not an id, a cycle), and `current` is
read again before each delete. An earlier form of this rule (collect
what is not a child of `current`) left a window, a rollback and an
adopting deploy between a read of `current` and a delete; this one has
none (from the review of this rule). What stays: the lineage, a version
rolled back from until the lineage rule has removed its `previous`,
the directories without a manifest and their descendants, and
everything behind an unreadable manifest. The lineage rule itself is
unchanged: it still rests on the retention window, as before. The
argument covers deploys and rollbacks. `backup restore --in-place` and
`app delete` followed by a new deploy replace the app instead; both
remove `current` before writing anything back, so against them the
protection is the read of `current` before each delete, and at most the
one delete already sent can land after them, as for the lineage rule: do
not run either beside a deploy or `assets collect` of the same app. A
command added later that moves `current` any other way must revisit
this rule. A pass cut short after deleting a manifest leaves a
directory without one, which then stays.

Amended (2026-12-11, #563): a restore and an app deleted and deployed
again no longer race a collection of the same app. Both rules of step
4 now read, before each object they delete (the lineage rule used to
read `current` once per version), `current`, the app's tombstone, its
restore fence (`restoring`) and the `restored` and `recreated` markers,
and stop if any of them changed since the pass planned; a pass plans
nothing while the app has a tombstone or a restore fence. `app delete`
writes the tombstone before it removes anything, and `deploy
--recreate` is refused until `LATE_WRITES` (40 s), plus the bucket
stamp's resolution, after the tombstone's bucket stamp and the stamps
of the app's nodes' last heartbeats, judged on the bucket's clock: the
stamp of a probe object it writes, plus the time elapsed since (#577:
it used to compare its own clock with the tombstone's `at` and the
heartbeats' times, so a recreating machine whose clock ran ahead did
not wait; no machine's clock is compared with another's now); `backup
restore` writes its
fence before anything else, and, when it writes the deploy back
(`--deploy backup`) in place or into an app that has a `current`,
waits as long after the fence's stamp, plus the bucket stamp's
resolution, before it writes a version. So a delete a pass sent before the tombstone or the fence has landed
before either command writes a version, and none is sent after. Every
writer of `current` then checks that each object of the version it
named is there (the manifest, the components, the `.config` files; the
static assets keep their own markers, ADR 0030): a deploy writes a
missing one again from what it uploaded or copied, a restore from the
backup, and a rollback, which holds no copy, puts `current` back to the
version it named and fails. A deploy of what is already current, which
writes no `current`, checks that version too (#577) and writes again a
missing component or front it was given, once its digest is the one the
manifest names; one it was not given (kept from the current version)
fails the deploy, naming it. So deploying the same components again
repairs the current version. A missing manifest or `.config` still
fails the deploy when it reads the current version, before this check.
What this rests on, as the lineage rule always has: a delete lands within that wait of the read that preceded
it (a bucket client's request timeout, 30 s by default). A pass paused
longer between its read and its delete is not covered; the check after
the write narrows that window but cannot close it. Nor is the lineage
rule's own window, older than this amendment and found in its review:
while one delete of an ancestor beyond the five kept is in flight, six
rollbacks in a row can make that ancestor current, and a rollback's
check finds it whole only if the delete landed first. Rollbacks walk
one version at a time, so this needs six of them within one request
timeout. The advice not to run either
command beside a deploy or `assets collect` of the same app is
withdrawn for version directories; the static assets' own collection
(ADR 0030) is outside this amendment and unchanged (it reads `current`
again only every 100 deletes, and neither the tombstone nor the fence),
so for an app with static assets the advice stood, until the next
amendment.

Amended (2026-12-11, #576): the static assets' collection (ADR 0030)
reads the same five things of the app (`current`, the tombstone, the
restore fence, the `restored` and `recreated` markers) when it plans,
and again before each asset object it deletes, after the read that
checks the object is still as listed, so that the read of the app is
the last request before the delete; it stops if any of them changed,
and plans nothing (and writes no collecting marker) while the app has
a tombstone or a restore fence. A restore that writes the deploy back
also waits after its fence when the app root holds anything under
`_assets/`, since the asset pass, unlike the version rules, runs
without a `current`. The advice not to run a restore or a delete and
recreate beside a deploy or `assets collect` of the same app is
withdrawn for apps with static assets too, on the same bound and with
the same exceptions as above: a collecting process paused longer than
a request timeout between its read and its delete is not covered.

Found in this amendment's review, for every rule: a read of the app
can observe it before the tombstone or the fence and still return a
request timeout later, and the delete after it can land a request
timeout later again, past `LATE_WRITES`. Every rule (the lineage rule,
the rule outside the lineage and the asset pass) now sends a delete
only after a read of the app that took at most 2 s from its sending
(`WATCH_BUDGET`); a slower read stops the pass. A delete then lands
within 2 s plus a request timeout of the tombstone or the fence, which
leaves 8 s of the margin of `LATE_WRITES` (both waits are timed on the
bucket's clock and add the stamp's resolution, #577). Those 8 s cover
any stall of the collecting process between the read and the sending
of the delete (no request is awaited between them), so "paused longer than
a request timeout" above reads, for every rule, "stalled for more than
what those 8 s leave". Still not covered, as before this amendment: a
delete the bucket client sends again after a 5xx, 429 or 408 answer
(`object_store`'s default retries, which may resend it minutes later,
as `LATE_WRITES` already notes for the nodes' writes), and the
client's credential refresh delaying the first sending of a delete.

Amended (2026-12-11, #577): the bound the amendments above rest on is
now enforced on the collector's side, whatever `AWS_TIMEOUT` says.
Every delete a collection sends (the lineage rule, the rule outside
the lineage, the asset pass and its markers) goes through a client of
the bucket with no retries (`max_retries` 0), so the client never
resends one after a 5xx, 429 or 408 answer or a failure in transit;
the pass sends it again itself, behind a fresh read (of the app; for
the asset pass's `deploying` and `collecting` markers, of the marker),
at most three times in all, and stops if that read finds the app
changed. Each delete is started at most 3 s after the sending of the
read before it, or the app is read again first, and is given up 10 s
after that sending (`DELETE_BUDGET`), whatever `AWS_TIMEOUT` says;
what the client awaits before the request leaves (a credential
refresh, a connection) counts against those 10 s. Time is measured by
the monotonic clock and by the wall clock, and the longer one counts
(the monotonic clock stops while the machine is suspended; a wall
clock that went back counts as the budget spent): before the delete
starts, and before every poll of it while it is pending (at least
every 100 ms); the pass's 5-minute
deadline uses the same rule. So the read (at most 2 s) and the delete
together end, on the collector's side, within 10 s of the read's
sending (plus at most one 100 ms check and the scheduling delay of
the collecting process), against the 40 s of `LATE_WRITES`: the
nearly 30 s left cover a delete the client gave up on while the
bucket was applying it, more than the 10 s margin over a request
timeout the wait always had. This assumes the wall clock is not
stepped back, during a delete, by as much as a suspend lasted: the
two clocks together then see the suspend (a suspend-aware clock is
not portable). The
HTTP layers below the client may still send a request again within
those 10 s where the bucket did not process it (a pooled connection
found closed before the request was written, an HTTP/2 stream the
server refused) or on a redirect; such a send stays inside the budget,
so the bound holds, and it holds for any client given to the
collector, since the budget, not the absence of retries, bounds it:
without retries, the read before each resend sees a tombstone or a
fence written meanwhile. Not covered: a delete the bucket applies more
than 30 s after the client gave up on it, a collecting machine
suspended or frozen after it handed a delete to its HTTP connection
and before the request was written (it is written on resume; the next
check gives up waiting for it, but cannot recall it), and six rollbacks in a row
while one delete of an ancestor is in flight (from #563). The pass's
own `_assets/collecting` marker is still removed through the usual
client: no other writer uses its key, so a resent delete of it removes
nothing else.

Amended (2026-12-23, #578, 0.19.0): **a version's id is never used
twice.** The windows above that a delete of a version directory could
reach by landing late had one cause: the same name could come back to
life. A rollback made `current` name an old version again, a deploy of
the same content over the same version found or wrote the same
directory, and an app created again got the ids of the one deleted. Now
every deploy and every rollback draws a new id ([ADR
0013](0013-access-rules-and-config-in-deploys.md#version-ids)), and a
rollback writes a copy of the version it goes back to, components copied
inside the bucket, before it switches `current` to the copy. So `current`
only moves to a directory its own command has just written. A pass
deletes only from versions that were behind `current` when it planned,
and none of those is named by `current` again: a delete may land at any
time, sent by a process that was frozen, resent, or applied by the bucket
hours later, and takes nothing of the version an app runs. A rollback
that meets a collection of the version it copies has the whole copy
before the switch, or fails and changes nothing. No marker, no wait and
no clock is involved, and nothing new is stored: the copy is a version
like another.

What this gives up. A deploy tried again after it stopped uploads its
components again, where it used to find them. A rollback takes the time
of a copy inside the bucket, as a deploy that changes only configuration
does, and the version it makes current has a new id; the command names
both.

The rule outside the lineage changes with it. The manifest is now the
first object of a version written, so a directory a stopped command left
says what it was made from, and goes once that can no longer be current.
A directory that names no `previous` (a first version, or a rollback's
copy of one) goes once the lineage no longer reaches such a version. A
rollback under way copies the version before `current`, which a pass
always keeps, so the copy's `previous` is in the lineage until the switch.
One case needs its own rule: a delete sent long before, when that version
was far behind `current`, lands late and takes its manifest after the
rollback read it. The copy's `previous` can then no longer be told, so
nothing outside the lineage is collected while the version before
`current` has no manifest, until the next deploy. With that, this rule
does not rest on the retention window either.

*An answer lost on the switch.* A rollback that failed after its write of
`current` landed would be run again and go two versions back. After any
error of that write, a deploy and a rollback read `current`: the id is
theirs alone, so if it is there, or is the `previous` of the version
there, the switch took place.

*A current version that lost its manifest.* `current` can still come to
name a version without its manifest or one of its configurations (the
case below, an object removed by hand, a bucket restored in part). A
deploy starts from the current version and a rollback reads it, so both
are refused, and `app delete` was the only way out. `wasmkeep deploy
--replace-lost-version` takes its place, and keeps the app's actors and
files, which do not depend on it. It is the app's next deploy, not a
first one: the same conditional write over the `current` read, the next
`seq`, the app's upgrade floor, its live nodes and every gate. If only a
configuration is lost, the manifest still says the rest: the deploy
starts from it as any other, asks for that configuration again, and names
the lost version's `previous` as its own, so a rollback goes past it. If
the manifest is lost, the new version names no `previous`, and nothing
says any more what the lost one was, so the command must: an access rule
for each class (a class
without one is open to the network), and every class the bucket still
shows, by the objects left of the version and the ownership records of
its actors, either given or left out by name (`--without`). What leaves no
trace (rate limits, connections, assets, idle limits, modes of writes,
required names) is named in a warning before the switch, and so are static
assets the bucket holds and the deploy does not give. What is left of the
lost version is removed after the switch, since without a manifest no
collection would take it. The flag is refused while the version can be
read, over a manifest that is there but cannot be (perhaps from a newer
WasmKeep), and for an app without a current version. Before it replaces
one, it asks a second time after 2 s, and refuses if a listing shows the
manifest: a store whose answers lag must not lose a healthy version. A node that runs the lost version goes on serving it and
follows the replacement; one that starts meanwhile cannot load it, and
does not start.

An app deleted and created again while its first deploy was held: the
deploy reads the `recreated` marker before it writes, before the switch
(refused if it changed) and after it (the version is then written again
under another id, since a delete of `app delete` may still reach the
first).

*Considered: a marker in a version's directory, written before its first
delete and looked for by a rollback.* It closes the rollbacks' window,
but the marker must outlive the directory (an object written again after
it is not fenced), so one object stays for each version ever deployed. It
also refuses a rollback to a whole version when the collection that wrote
it stopped there, and needs its own rule for an app created again.

*Beside an older `wasmkeep`.* No format changes: a version id was always
an opaque name to every reader. A rollback by 0.19 beside a collection by
0.18 is safe from every late delete of the version it copies, but not from
the case above, which 0.18 does not know: if that version loses its
manifest while the rollback runs, only the retention window (an hour by
default) protects the copy from a 0.18 collection. A rollback by 0.18 still names the old version
itself, and a deploy by 0.18 still hashes its id: those commands keep the
windows of #577 until the app's upgrade floor, at 0.19, refuses them.

What still rests on time: `backup restore --in-place`, which writes back
the ids it saved. What is not covered: a first deploy whose process died
as it sent its write of `current`, when that write lands after the app
was deleted, waited out and created again.

## Plan

One PR each, with tests that fail before it:

1. This ADR; ROADMAP and `docs/cluster.md` ("Not yet") link it. (Done.)
2. (Done: `collectable` with seven unit tests, including the review's
   interleaving for condition 2, scripted. The simulation models snapshot
   contents and snapshots right after a restore, and owners collect by the
   rule with deletes that land late: over 200 seeds, about 4,500
   acknowledged writes, all restored, and 5,800 objects collected.
   Deleting the segment at `P` is caught at seed 28. Dropping the
   generation guard is not reached by the simulation within 5,000 seeds,
   even with periodic snapshots made to fail and owners pausing after a
   restore: it needs two held uploads and a snapshot right after a
   restore in one narrow window. The unit test scripts it instead,
   restore failing with `Missing` without the guard.) Planned as:
   `collectable(listing, h, S)` in `wasmkeep-cluster` with unit tests (the
   kept set, earlier generations at any txid, a late segment of an earlier
   generation after collection, the guards, a delete's reset). The
   replication simulation (`sim/tests/madsim_replication.rs`) gains owners
   that collect by the rule through a delete client whose requests can
   land late. Before that, the simulation must model what it currently
   does not: snapshot contents (each snapshot records the positions it
   holds, so an acknowledged write below a snapshot counts as restored
   when it is in the plan's snapshot), and a final check that re-plans
   with the snapshots instead of walking every chain back to the empty
   database; and snapshots taken right after a restore, at the restored
   head, as the server does once 64 segments were restored. Unsafe
   variants some seed must catch: keeping only `S` (not the segment at
   `P`), and collecting without the generation guard. (Collecting after a
   late snapshot is not unsafe, see condition 1, so it is not a variant.)
3. (Done: `Collector` in `replica.rs`, triggered from the periodic
   snapshot and after a delete; `--history-retention-secs`, default 3600;
   `wasmkeep_history_collected_total` and `_collect_failures_total`; three
   cluster tests, plain and over TLS, the retention one failing when the
   window is ignored. The flag is named `--history-retention-secs`, like
   the CLI's other durations. Not covered by a dedicated test: a pass
   stopping when the lease is lost.) Planned as: the server pass:
   `ship_snapshot` reports whether it created the
   snapshot; collection after a qualifying snapshot, the retention flag
   (`--history-retention`, 1 h), a metric for objects collected and passes
   failed, delete snapshots collected without the window, passes queued
   per actor. Cluster tests: the prefix shrinks to `S`, the segment at `P`
   and what follows; a restore on another node after a collection; a
   deleted actor leaves two objects; nothing is collected while the lease
   is lost.
4. Deploy artifacts. (Done: `AppRef::collect_versions` in
   `crates/wasmkeep-server/src/apps/collect.rs`, run by `wasmkeep deploy`
   after it changed `current`, with `--version-retention-secs` (default
   3600). The current version and `KEEP_PREVIOUS` (5) before it are kept;
   only the current version's lineage is a candidate, so a directory a
   concurrent deploy is still writing, or a failed deploy left, is never
   touched, nor the versions a rollback stepped back from (rollback
   re-points `current` at an existing version): those leak, a few small
   objects each. Manifest first, candidates oldest first (a pass cut short
   strands nothing reachable), `current` re-read before each version, the
   window counted from when a version stopped being current (its
   successor's manifest), only plain ids followed, and an unreadable
   manifest never deleted (from the review of step 4). Unit tests and a
   cluster test with a node following the app.)
5. `benches/restore.rs` rerun at 10,000 writes after collection; the benchmarks
   page updated. (Done: `restore/collected/N` and `list/collected/N`,
   recorded in `bench/results/2026-11-05-4c8b21a.csv`: at 10,000 writes a
   restore takes 1.23 ms after collection against 6.13 ms before, and the
   listing 1.7 µs against 1.72 ms; the collected prefix holds at most 65
   objects. [Benchmarks](../benchmarks.md#restore-against-history-length).)

## Decisions on the open questions (2026-11-05)

1. **Retention window: 1 hour**, configurable (`--history-retention-secs`,
   0 allowed), except after a delete (see "Deleted actors").
2. **Deploy artifacts: in this ADR** (step 4 of the plan).
3. **Idle actors: acceptable for now.** Collection follows writes, so an
   actor that stops writing keeps its last interval of history (fewer than
   64 segments) plus whatever was younger than the window at its last
   pass, until it writes again.

   Amended (2026-12-09), by [ADR 0042](0042-compacting-an-idle-actors-history.md),
   shipped in 0.8.0: this is no longer true by default. A node compacts
   an idle actor's history one retention window (plus the clock-skew
   bound) after the actor's hold was released: an idle snapshot at the
   head, then a pass that leaves that snapshot and the segment at the
   head, two objects. After that, `actor restore` and `--at` reads to an
   earlier position of that actor are refused, as for any position older
   than the window; keeping a position longer takes a longer
   `--history-retention-secs` or a backup with `--history all`
   (ADR 0033). `--no-idle-compaction` on `serve` turns this off, and then
   the sentence above holds again.

## What can still go wrong

- An actor whose periodic snapshots keep failing is never collected: its
  prefix grows as today (the failure is logged; the history-length benchmark
  measured that case without snapshots).
- Collection deletes history: a bug in the rule loses data. Hence a pure
  rule shared with the simulation, the retention window, and a metric.
- Clock skew beyond the bound breaks the acknowledgement rule, and with it
  this one, exactly as it breaks leases (ADR 0007).
- Not this ADR's to fix, but met on the way: because the planner prefers
  segments, a prefix whose only object of the highest generation is a
  snapshot can have its head displaced by a late segment of a lower
  generation. Collection avoids it by keeping the segment at `P`. An
  actor's first snapshot (uploaded when the bucket had nothing for it) has
  no segment under it, but the only earlier uploads that can still land
  there are other first snapshots (an owner uploads segments only after
  its first snapshot was acknowledged), and a snapshot of a higher
  generation outranks them.
- Restore lists the prefix once (ADR 0007; twice before 2026-11-07);
  collection bounds the size of that listing, not its existence.

## Amendment of 2026-12-12: deleted actors' last objects

[ADR 0054](0054-ownership-records-that-are-removed.md), from `0.15`: a
deleted actor's reset segment and the snapshot at it are no longer kept
for good. They go with its ownership record once the record was not
written for `ended_record_age`, the app's generation floor raised first
to carry the generation they did.

## Amendment of 2026-12-24: an erase ends at its reset

One pass runs at a time for an actor, and requests that come meanwhile are
merged into one. An erase after a delete, merged with the collection of a later
snapshot, gave it its window of zero: the pass deleted at once everything below
the later snapshot, the reset too, and what the actor's new life had written.

The reset is what says when the delete came. Without it, a restore asked for
before the delete took it for an older one, collected long ago ([ADR
0033](0033-data-access-export-and-online-backup.md), section 6, step 2), and
brought the deleted data back. A delete request that waits is ordered by the same
time. It takes a pass that hangs or fails for as long as an actor needs to delete
itself and write up to its next snapshot, and a request that waits meanwhile.

So the window of zero is for what came before the reset, and for nothing else
(`replication::split_erased`). The promise of an erase is unchanged: the data
is gone at once, since the reset and the snapshot at it hold no row. They, and
what was written since, keep the ordinary window.

Checked by `a_restore_asked_for_before_a_delete_stays_superseded_after_a_merged_erase`
(`tests/cluster/restore.rs`) and, on the merged request,
`a_merged_erase_leaves_the_reset_and_what_came_after_it`.
