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
Use the names from the [project file](../project-file.md). The class
must belong to this version and have internal access. A front cannot
receive a job.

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
The stored timeout is 1 to 3,600 seconds. This build can run 1 to 25.
Check that limit with cron and the zone. A longer timeout still reads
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

One strict actor, `wk-jobs/main`, serves an app. It never expires.
An app with jobs must rename any class called `wk-jobs`. Other apps
keep the name. Only tests install the component in this build.

The class has internal access. The host also checks the caller before
routing. Only a platform command can reach this one mailbox. The actor
checks the full caller address, `TENANT/_command/main`. The host sets
that header itself. No app can name a class `_command`.

### Stored form 1

The scheduler row holds the form, app, highest deploy sequence and
digest of the request. Refuse any other form. A repeated apply of the
same bytes arms the alarm again. Refuse a lower sequence or different
bytes at the same sequence.

Keep one SQLite row per job. Store the definition, the sequence that
last changed it, pause, next date, wake, active run, attempt, retry,
start, missed count and last answer. Keep each named zone once.
A change of its bytes changes the jobs that use it. Keep pauses and
history on a change. Drop pending retries. An unanswered call needs
confirmation that the old target has drained before a change or removal.

The platform posts under `/wasmkeep-jobs/v1/`. Use `apply` with
`apply_body`, or `apply-drained` after closing admission and draining
the old targets. The latter is an assertion by the platform. This
component cannot check a cluster for calls still in flight.
Use `list`, `show/NAME`, `pause/NAME`, `resume/NAME` and `run/NAME`.
A run request carries an id of 1 to 128 UTF-8 bytes. Keep up to 64
accepted ids per job for a day. Check duplicates first. Refuse a new
id while paused, busy or full. Acceptance sets the alarm to now.
After expiry, reuse can start new work. Pause lets active work settle.

### Delivery and delay

Use the actor's one alarm and the existing [alarm index](0009-alarms-in-a-cluster.md).
Pick the earliest wake, then the name on ties. Clear the alarm when
there is no wake. A spread sets the earliest start. A retry takes
its place at its new time. After an outage, the calendar picks only
the latest date. Count dates skipped during the outage or the run.

Commit the run and recovery alarm together before calling. An unanswered
attempt repeats with the same id and number. Commit the result and
next alarm together. Save success, status, trap, timeout or cut off.
Discard the reply after at most 4 KiB. No body goes into the row.
As for [workflows](0019-workflows-as-an-sdk-pattern.md), the target
must record the id with its effect. A timeout stops the wait. The
target may still finish. Its mailbox serializes calls to that address.
Outside effects can overlap.

One event makes one call. One slow call can delay all 255 peers by
25 seconds plus storage and delivery time. With 255 such calls ahead,
the last start waits 6,375 seconds in calls alone. Further attempts,
storage delays and recovery can add time. There is no total delay bound.
The queue test with 1,000 jobs goes beyond the manifest limit.
[Call-many](0025-calling-several-actors-at-once.md) can start 16 calls
together. They share one deadline and wait for the slowest. Keep one
call per event for separate limits and simple recovery. For independent
starts use one actor per job in a future design. That costs one alarm
and one state history per job.

## Rollout

[ADR 0043](0043-rolling-upgrades.md) requires a floor of at least 0.26
and the word `jobs` from every live node of the app. Only a node that
runs jobs may say it. This build never does.

This build can inspect and back up 11. It refuses to install it even
with every node stopped. It refuses a deploy over it, a rollback from
or to it, and a restore that would install or keep it. A node stops at
startup. A follower keeps its previous version, reports unready and
retries. A reader of 0.25 refuses the header itself.
