# 0062. Scheduled jobs in a version

Accepted, 2026-12-28. Stored form and isolated scheduler. Publication stays off.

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
job NAME CRON ZONE CLASS ACTOR PATH ATTEMPTS TIMEOUT_SECONDS
```

Separate fields with one space. End each line with LF. Use standard
padded base64 for RULES, CRON and ACTOR. Use UTF-8 for the actor name.
The address grammar and the access rule are part of form 11.
The tenant, class and job names match `[a-z][a-z0-9-]{0,63}`.
The decoded actor name takes 1 to 256 UTF-8 bytes. Reject `.`, `..`,
a slash or a control character. The target class must belong to this
version and have `internal` access. A front cannot receive a job.
Check these rules even for a backup. The [project file](../project-file.md)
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

Write both numbers in decimal without signs or leading zeros.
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

Backup and app copies carry each manifest whole. Prune keeps the rules
as long as it keeps that version. There is no separate object to collect.

## Scheduler in isolation

Use one strict actor per job, `wk-jobs/NAME`. Each has its own SQLite
database, alarm and history. It never expires. An app with jobs must
rename any class called `wk-jobs`. Apps that have never used jobs keep
the name. Only tests install the component in this build.

The class has internal access. Only a platform command can reach it.
The host checks the caller before routing. The actor checks the full
address, `TENANT/_command/main`. The host sets that header. No app
can name a class `_command`.

### Which version to follow

Use the manifest and sequence the deploy follower installed together.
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
A refusal at this check spends no attempt.

A command names the sequence it expects. A node still on the previous
version refuses the new command. A node known to be behind withholds
the snapshot and wakes its follower. An actor already on a newer
sequence cannot run on an older one. Alarm delivery retries.
Before either the holder or the row has seen a change, the holder can
still admit a call under the old version. Publication alone does not
stop calls across a cluster.

### Stored form 1

Keep one row. Store the form, app, highest sequence, digest of the job
and zone bytes, and the sequence of the last change. Keep pause, next
date, time already covered, alarm time, active run, attempt, retry,
start, missed count, accepted request ids and last answer.
Refuse any other form. An older sequence changes nothing. Refuse a
different definition at the same sequence. An unchanged definition
keeps its run and dates. Repeating apply repairs a lost alarm.

A change drops pending retries. On absence, clear the alarm and leave
the row at rest. No sweep of old names is needed. An absent job with
an alarm learns this on its next wake. One already asleep needs no
message. A rollback has a higher sequence. It finds the pause, last
answer and request ids at the same address.

Check the host again when the target answers. Save the answer even if
the lookup fails. If the job went away, clear the alarm in that same
commit. A later wake always checks the version before a retry.

If a crash lost the answer, keep that run across removal. It blocks a
new definition until the platform closes admission and drains the old
target. Only then may the platform send `apply-drained`. The component
cannot prove a cluster has drained. An accepted manual run that never
left the actor needs no drain.

### Starting a version

The platform posts to each job. The path after the initial slash is
`wasmkeep-jobs/v1/SEQUENCE/apply`. The body carries no definition.
A pass takes one version and returns failures by name. Keep at most
16 calls in flight. Give each eight seconds. Start another as each
finishes. There is no shared timer for these jobs.

The next step will connect this pass to each node's deploy follower.
The follower requests it at startup and on each switch or rollback.
Keep at most one pass active per app on that node. Retry a
failed pass from the current snapshot after one second. Double the
wait up to one minute. A newer sequence supersedes pending work.
If a node dies halfway, the other followers make their own passes.
A lone node repeats the whole pass on restart, even if the sequence
has not changed. No completion record can hide a missed name.
A pass never asserts a drain on its own.

### Operator calls

Use the same address and path with `show`, `pause`, `resume` or `run`
in place of `apply`. List uses the same bound and timeout to ask each
current name for `show`. Return rows in name order. Mark a missing or
mismatched answer with the name and `unavailable: true`.

A run request carries an id of 1 to 128 UTF-8 bytes. Keep up to 64
accepted ids for a day. Check duplicates first. Refuse a new id while
paused, busy or full. Acceptance sets the alarm to now. After expiry,
reuse can start new work. Pause lets active work settle.

### Delivery and delay

Use the existing [alarm index](0009-alarms-in-a-cluster.md). Each job
wakes on its holder at its own spread. After an outage, consider only
the latest date. Count dates skipped during the outage or the run.
A thousand jobs at midnight have a thousand independent alarms.
The test uses separate actors. One manifest still holds at most 256 jobs.

Commit the run and recovery alarm together before calling. An unanswered
attempt repeats with the same id and number. Commit the result and
next alarm together. Save success, status, trap, timeout or cut off.
Discard the reply after at most 4 KiB. No body goes into the row.
As for [workflows](0019-workflows-as-an-sdk-pattern.md), the target
must record the id with its effect. A timeout stops the wait.
The target may still finish. Two jobs calling one target serialize
in its mailbox. Each keeps its own dates. Other targets can start
while a slow call runs. Capacity and delivery still affect start times.

## Rollout

[ADR 0043](0043-rolling-upgrades.md) requires a floor of at least 0.26
and the word `jobs` from every live node of the app. Only a node that
runs jobs may say it. This build never does.

This build can inspect and back up 11. It refuses to install it even
with every node stopped. It refuses a deploy over it, a rollback from
or to it, and a restore that would install or keep it. A node stops at
startup. A follower keeps its previous version, reports unready and
retries. A reader of 0.25 refuses the header itself.
