# 0062. Scheduled jobs in a version

Accepted, 2026-12-28.

## Context

A time zone name can mean different dates on two nodes. Their installed
rules can differ. A rollback must also recover the rules of its own day.

## Decision

Use `wasmkeep-manifest 11` only for a version with jobs. Keep formats
1 to 10 byte for byte. Keep token 3 in `current`.

After the table, write the zones in strict name order. Then write the
jobs in strict name order. A version has 1 to 256 jobs.

```text
zone NAME SHA256 RULES
job NAME CRON ZONE CLASS ACTOR PATH ATTEMPTS TIMEOUT_SECONDS CONTINUITY_SEQUENCE
```

Separate fields with one space. End each line with LF. Use standard
padded base64 for RULES, CRON and ACTOR. Use UTF-8 for the actor name.
The address grammar and the access rule are part of form 11.
The tenant, class and job names match `[a-z][a-z0-9-]{0,63}`.
The decoded actor name takes 1 to 256 UTF-8 bytes. Reject `.`, `..`,
a slash or a control character. The target class must belong to this
version and have `internal` access. A front cannot receive a job.
Check these rules even for a backup. The [project file](../reference/project-file.md)
uses the same names.

UTC is built in. It has no zone line. Write each other zone used by a
job exactly once. Write no others. Use the whole TZif file, up to
128 KiB before encoding. Check that bound before decoding. SHA256 is
the lowercase hex SHA-256 digest of the decoded bytes.

Cron text is 1 to 256 bytes of printable ASCII. Use one space between
fields and none at either end. The definition has no user body.
The scheduler sends JSON with `job`, `scheduled_ms`, `attempt`,
`run_id` and `manual`. The planned time precedes the spread.
The path can include a query. It starts with exactly one slash and
takes up to 1,024 bytes of printable ASCII. Omit spaces and `#`.

Write numeric fields in decimal without signs or leading zeros.
Allow 1 to 100 attempts, including the first. The default is 12.
The stored timeout is 1 to 3,600 seconds. The call limit is 1 to 25.
First check that this build runs jobs. Only then check the zones,
timeouts and crons. A longer timeout still reads
and backs up. The default is 25 seconds.
This is the default call deadline between actors. The event has
30 seconds and keeps 5 to answer ([ADR 0025](0025-calling-several-actors-at-once.md)).

The build sets the retry delay. It doubles from one second up to five
minutes. This lets a build adjust the load during an outage without
changing the job or requiring a deploy.

The scheduler keeps the enabled or paused state and the last run outside
the version. A rollback must never restart a paused job.

Readers check the structure, bounds, references and digests. Writing
the result must give the same bytes. Only a build asked to run or
deploy a version interprets cron and the stored rules. It reads no
local zone files to interpret a stored version. This keeps old versions
readable if either parser changes. The accepted and refused texts in
`manifest-11.txt` define the contract for later readers.

The whole manifest still fits in 1 MiB. All job fields count when
comparing versions. A change of rules alone makes a new version.
An unchanged deploy keeps its id.

Each present job carries a positive continuity sequence, no greater than the
selected deployment sequence. The writer preserves it only while the same job
name, definition and exact zone bytes remain continuously present. A new,
changed or re-added job takes the new publication sequence. Removal stores no
entry. A follower can therefore distinguish an identical re-add from an
unchanged job even if it skipped the removal version or restarted afterward.
The marker is part of version identity, not a project setting.

Backup and app copies carry each manifest whole. Prune keeps the rules
as long as it keeps that version. There is no separate object to collect.

## Scheduler

Use one strict actor per job, `_jobs/NAME`. Each has its own SQLite
database, alarm and history. It never expires. No app class can start
with an underscore. The name `wk-jobs` is an ordinary app class name.
An app can use it with or without jobs. Only `_jobs` names the scheduler.

The class has internal access. Only a platform command can reach it.
The host checks the caller before routing. The actor checks the full
address, `TENANT/_command/main`. The host sets that header. No app
can name a class `_command`.

### Which version to follow

Use the manifest and sequence the deploy follower installed together.
The deploy swap retains the platform class even when the last job is
removed. It publishes the snapshot with the classes and sequence only
after every fallible preparation succeeds.
The follower already watches the app's change marker and checks
`current` ([ADR 0008](0008-deploy-and-rolling-upgrades.md)).
There is no extra bucket poll. No job reads the bucket or lists actors.

On apply and on each alarm the actor asks `env.get` for
`WASMKEEP_HOST_JOB`. The host reserves this name. It looks up the
calling actor's own name in one in-memory snapshot. It gives the app,
sequence and either that job with its exact zone bytes or an explicit
absence. If that lookup fails, stop before applying or dispatching.
After the durable write, the host checks the sequence and target again
before routing the call. It takes the deadline from the same definition.
On refusal keep the run ID and attempt number. Commit the unsent state,
alarm and any newer definition together. A missing host view does not
prevent this commit. Wait one second, then double up to one minute.
Keep the delay for this attempt in one optional SQLite row in `refusal`.
A refusal cannot clear an earlier unanswered delivery. Wait for that
delivery's deadline before trying again.

A command names the sequence it expects. A node still on the previous
version refuses the new command. A node known to be behind withholds
the snapshot and wakes its follower. An actor already on a newer
sequence cannot run on an older one. Alarm delivery retries a missing
snapshot or a storage error.
Before either the holder or the row has seen a change, the holder can
still admit a call under the old version. Publication alone does not
stop calls across a cluster.

### Stored form 1

Keep one row per actor. Store the form, app, highest deploy sequence,
digest encoding, digest and revision. The revision is the sequence
of the last change. Keep the pause flag, next date, time covered,
missed count, accepted request ids and their expiry times. Store the
active run, retry time, attempt start and alarm time. A run holds
its id, revision, planned time, attempt number and manual flag.
Keep the last run, kind, status, start, finish and failure flag in
separate columns. Build the JSON answer on request.

Encoding 2 hashes the continuity sequence and framed job and zone bytes with
SHA-256. The internal host envelope carries that sequence with each present
definition. Absence has an empty digest. Refuse any other digest encoding,
including the unpublished encoding-1 preview, both when opening a scheduler
and in restore preflight. Do not silently replace a digest at the same
sequence. A different digest at one sequence is always an error.
At a higher sequence, treat a different digest as a change.
An unchanged apply writes only to repair a missing or wrong alarm.

Refuse unknown forms. A writer of form 2 must first raise the app's
upgrade floor to a release that reads it. Every node that can still
serve the app must understand that form.

A change drops pending retries and unsent work. When an actor observes removal,
it clears the alarm unless a start is unanswered. An absent job's next alarm
can perform this cleanup; re-adding it first still changes its continuity and
cannot revive the old pending work. Keep the old unanswered start's deadline across
changes and removal. Until then, `show` reports `draining` on a
replacement. At the deadline record a timeout for the old run.
Release the new schedule or clear the alarm if the job is gone.
No separate command ends the wait. A rollback has a higher sequence.
It finds the pause, last answer and request ids at the same address.

Check the host again when the target answers. Save the answer even if
the lookup fails. If the job went away, clear the alarm in that same
commit. A later wake always checks the version before a retry.

### Recovery

If the form or digest encoding is unknown, leave the row and alarm alone.
Do the same when the scheduler sequence exceeds the local deploy.
Fail the event so the platform backs off. A compatible node or a newer
deploy can resume delivery. Report the reason once while it persists.
`show` gives the reason and `list` marks the job unavailable.

Clear the alarm for a broken invariant in a known form. This includes a
different definition at the same sequence. Keep the row and log the reason.
Use `actor restore _jobs/NAME` with a matching backup and app. Apply again
to repair the alarm.

A row from another app also stops delivery. For a renamed copy, use
`actor delete _jobs/NAME` on the copy, then deploy again. This loses the
pause, last answer and request IDs. Check the target's effects first.
Start copies with `--no-alarms`. This also refuses new manual runs.

The host also records a deploy before it lets an actor run. If that
number is ahead, the host refuses even to open the job for a command.
It advises checking the deploy and restoring a matching backup. Log the
alarm failure once and wait for a deploy. Keep the alarm on disk for a
node that is up to date.

An in-place restore can keep an older deploy. A single actor can
also come from a later backup. In the replayed database take the higher
of the row sequence and the host's recorded deploy. Check that number
before staging an actor. For a whole app, check
the highest restored sequence against the chosen deploy. Check a
kept deploy again under the restore fence. Refuse a lower sequence.
Choose a matching backup or a newer deploy. Never lower the row's
sequence to make it fit.

### Starting a version

The platform posts to each job. The path after the initial slash is
`wasmkeep-jobs/v1/SEQUENCE/apply`. The body carries no definition.
A pass takes one version and returns failures by name. Keep at most
16 calls in flight. Give each 35 seconds. Start another as each
finishes. There is no shared timer for these jobs.

A versioned service starts one reconciliation task. Startup requests a
complete pass; a successful deploy swap requests its new sequence.
Keep at most one pass active per app on that node. Retry a
failed pass from the current snapshot after one second. Double the
wait up to one minute. A newer sequence supersedes pending work.
An active bounded pass finishes before another starts. Shutdown cancels
the pass and stops the task before closing the actor mailboxes. Repeated
startup requests cannot create a second task or revive a stopped one.
If a node dies halfway, the other followers make their own passes.
A lone node repeats the whole pass on restart, even if the sequence
has not changed. No completion record can hide a missed name.

### Operator calls

Use the same address and path with `show`, `pause`, `resume` or `run`
in place of `apply`. List uses the same bound and timeout to ask each
current name for `show`. Return rows in name order. Mark a missing or
mismatched answer with the name and `unavailable: true`. Include the
reason when the call failed.

The operator entry point takes an expected deploy sequence and a closed
operation. It uses one installed snapshot and refuses a changed or
unavailable sequence before routing. A service without the scheduler
reports that jobs are unsupported, including for list. Each successful
operator reply names the sequence and job; a duplicate manual request
also carries `duplicate: true`. Check both identities before accepting
an answer. The bucket adapter reaches this internal entry point only after
claiming the request and checking its freshness. It passes the requested
deploy sequence through to dispatch. Requests and replies use the existing
sealed command path when the app is encrypted. A service without an installed
scheduler, including a frontend-only node, reports unsupported without taking
the shared job claim; a capable node can still claim and answer that request.
A command prefers a matching successful reply to another node's unsupported
reply.

A job call has a distinct closed wire payload: a named `show`, `pause`,
`resume` or `run` with a manual request id. It cannot carry a caller, actor
address or custom path. Legacy map bytes are unchanged, and old map readers
cannot read a job payload. The bucket transport carries no whole-list call;
a command listing jobs uses bounded per-job `show` requests.

`wasmkeep app jobs` provides `list`, `show`, `pause`, `resume` and `run`,
with `--app TENANT/APP` and `--bucket`. It selects current once and reads that
immutable manifest. List uses at most 16 requests at once, each bounded to
75 seconds including bucket I/O and cleanup, and returns sorted unavailable
rows for jobs that do not answer. Named replies must match both the selected
sequence and job. Retries keep that sequence; they never retarget a new deploy.
Run requires `--request-id`; reuse it for an uncertain retry. Mutations record
intent before publication. An ambiguous publication or answer records an
unknown outcome; an accepted manual run records requested. `--json` returns
the full response. Services without a prepared scheduler refuse job commands
without claiming them on behalf of a capable node.

Commands wait in that job's mailbox. A `show` or `pause` behind a
25 second call can wait for its answer and commit. The 35 second
limit leaves five seconds after a full 30 second event. A pause
does not interrupt a call. After a command timeout, check `show`
before assuming the command failed: its outcome is unknown, and the
mailbox may still commit it.

If the time covered lies ahead of the clock, `show` gives `through_ms`,
`clock_ahead` and a repair hint. Check the clock, then use `resume`
even on a running schedule. Resume and a changed definition start
the calendar again from now. This can reopen a date. Its run id stays
the same. A manual start alone never resets the clock.

A run request carries an id of 1 to 128 UTF-8 bytes. Keep up to 64
accepted ids for a day. Check duplicates first. Refuse a new id while
paused, busy or full. Acceptance sets the alarm to now. After expiry,
reuse can start new work. Pause lets active work settle.

### Delivery and delay

Bind each dispatch to its selected deploy sequence and job name. The target
checks that sequence, the installed definition and its pinned class before
admission and again after mailbox, ownership, activation and replica waits,
immediately before entering the guest. A changed or unavailable version is
a host refusal: the handler has not run, so it does not spend an attempt.

Remote calls carry this context in the existing authenticated host metadata.
Only a peer advertising job support may receive it. Calls without this
context keep their existing wire form. A guest's 503 response or an unknown
delivery outcome still counts as an attempt; neither is proof of an unsent
call.

Use the existing [alarm index](0009-alarms-in-a-cluster.md). Each job
wakes on its holder at its own spread. After an outage, consider only
the latest date. Count dates skipped during the outage or a planned
run. A manual run leaves the calendar alone. After it ends, deliver
the latest due date once, with its usual spread.
A thousand jobs at midnight have a thousand independent alarms.
The test uses separate actors. One manifest still holds at most 256 jobs.

Commit the run and recovery alarm together before calling. For a saved
start, the alarm is the start plus that attempt's timeout. Commit the
result and next alarm together. Save success, status, trap, timeout
or cut off.

A 25 second call leaves about five seconds to save the answer.
If the answer is lost, record a timeout at the saved deadline. Spend
one attempt even if the actor died before sending. A retry keeps
the run id and raises the attempt number. At the limit, `last.failed`
is true and the run ends. An interruption is free only before a saved
start or after a saved refusal. A failed write of the timeout itself
can delay progress until storage recovers.

Discard the reply after at most 4 KiB. No body goes into the row.
As for [workflows](0019-workflows-as-an-sdk-pattern.md), the target
must record the id with its effect. A timeout stops the wait.
The target may still finish. Two jobs calling one target serialize
in its mailbox. Each keeps its own dates. Other targets can start
while a slow call runs. Capacity and delivery still affect start times.

## Rollout

Deployment changes carry jobs and their embedded zone rules as one optional
replacement set. An omitted set preserves both tables exactly; an explicit
empty set removes both. A whole-version deployment replaces the set. Before
publication, validate kept jobs against the resulting classes and access
rules, and require the typed manifest to round-trip through its stored form.
The deploy plan reports a job as changed when its definition or embedded
zone bytes change. Local execution support is checked before any recreation
of a deleted app, as well as before ordinary publication.

[ADR 0043](0043-rolling-upgrades.md) requires a floor of at least 0.26
and the word `jobs` from every live node of the app. Only a node that
runs jobs may say it. Versioned services advertise it only after scheduler
startup is ready. Unversioned services never advertise it. A reader of 0.25
refuses the header itself. A node that cannot run a selected manifest stops at
startup; a follower keeps its previous version, reports unready and retries.

Startup keeps the selected `Current` paired with the loaded version. The
loader retains its exact immutable manifest, including the embedded zone
rules, without reading `current` again. The scheduler uses that loaded snapshot
and sequence for its first reconciliation pass.

Startup compiles the embedded platform component through the service's
component cache before starting cluster membership. A versioned app tries
to install it even before the first job. If compilation or linkage fails,
log the error. An app without jobs can still start. It omits the `jobs`
capability and refuses a later version with jobs. An app with jobs must
stop. Unversioned services do not install the scheduler. Membership starts
without job support. A weak service callback supplies it only after linkage,
assets and the reconciliation worker are prepared. Shutdown or a finished
worker withdraws it from subsequent lease payloads. A payload captured before
shutdown may still arrive later; existing admission and lease checks remain
necessary.

Rollback and restore already carry stored manifests, rather than the loaded
`apps::Version` representation. Rollback copies the chosen content into a new
version at a higher sequence. It derives job continuity against the current
published manifest, never blindly copies the older markers. A continuously
unchanged job keeps its current marker; a changed or re-added job takes the
rollback's new sequence.

Restore checks the archived or kept manifest, including continuity bounded by
its selected sequence. An archived deployment and scheduler rows restore as a
unit with their markers intact. Keeping a newer deployment retains its markers;
at a strictly newer sequence, restored work with different continuity follows
the normal change/drain rules. At the same sequence, the row's digest must
match the selected definition, continuity and exact zone bytes; otherwise
restore refuses before mutation. The host's recorded deploy still supplies
its separate lower bound even when the guest row has not caught up.
Neither path lowers the row's required deploy sequence. Both retain the
manifest support and upgrade-floor checks.
