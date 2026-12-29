# Scheduled jobs

Scheduled jobs call ordinary actors on a cron schedule. Deploy the project to a
versioned app with an upgrade floor of at least 0.26 and job support on every
live node. Local `wasmkeep dev` and unversioned services do not run schedules.

## Write an ordinary actor handler

A job sends an ordinary `POST` to a fixed actor of its app. No language-specific
scheduler hook is needed. These six examples implement the same report:

| Language | Example | Component |
|---|---|---|
| Rust | [scheduled-job](../examples/scheduled-job) | `scheduled_job.wasm` |
| TypeScript | [ts-scheduled-job](../examples/ts-scheduled-job) | `scheduled-job.wasm` |
| Go, TinyGo or standard Go | [go-scheduled-job](../examples/go-scheduled-job) | `scheduled-job.wasm` or `scheduled-job-std.wasm` |
| Python | [py-scheduled-job](../examples/py-scheduled-job) | `scheduled-job.wasm` |
| C | [c-scheduled-job](../examples/c-scheduled-job) | `scheduled-job.wasm` |
| Zig | [zig-scheduled-job](../examples/zig-scheduled-job) | `scheduled-job.wasm` |

The demo project is `acme/scheduled-demo`. Its internal `reports` class receives
`POST /daily` on actor `main`:

```toml
[jobs.nightly]
cron = "0 3 * * *"
timezone = "UTC"
actor = "reports/main"
path = "/daily"
```

Cron uses five fields, down to the minute, with lists, ranges and steps.
`timezone` defaults to `UTC`. A run gets at most `attempts` attempts including
the first (1 to 100, default 12). `timeout_seconds` bounds the wait for one
attempt (1 to 25 seconds, default 25).
An app can declare up to 256 jobs. Each target must be an existing internal
actor class in the project.

The target checks the parsed host caller's **tenant, class and name**: its own
tenant, `_jobs`, and `nightly`. An internal class can also receive calls from
other actors or the front, so internal access alone is insufficient. The host
sets caller identity; an incoming HTTP header cannot impersonate the scheduler.

The request body has this shape:

```json
{
  "job": "nightly",
  "scheduled_ms": 1798412400000,
  "attempt": 1,
  "run_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "manual": false
}
```

`scheduled_ms` is the planned Unix time in milliseconds, before jitter.
`attempt` starts at one. `run_id` is a 64-character lowercase hexadecimal ID
that stays the same across retries of that run. A manual run has its own run ID;
it is distinct from the operator's `--request-id` used to deduplicate submission.

The examples use parameterized SQLite JSON queries to validate the five fields.
They save the report itself, its run ID and the exact response in one transaction
ending with a durable `COMMIT`. On duplicate delivery they return the saved
response, including after restart. A failed commit can already have landed:
cleanup attempts a rollback, and the caller must retry with the same run ID.
There is no external side effect in these examples.

For an outside provider, pass `run_id` as its idempotency key and save the
provider's result. A local transaction cannot roll back a provider request.
For longer work, start a workflow; then the scheduled job covers the workflow's
start, and the workflow owns the remaining steps and retries.

The examples retain their report IDs indefinitely. A real retention policy must
cover retries and recovery from backups. Deleting a deduplication record permits
that ID to take effect again. These examples are separate from `examples/jobs`
and the language-specific `*-jobs` examples of key-value, queue and workflow
clients.

## Inspect and control a job

Commands use the app's existing bucket request path, including sealed requests
and replies when the app is encrypted. Supply the normal secrets-key options for
that app. A service without an installed scheduler reports unsupported.

```sh
wasmkeep app jobs list --app acme/scheduled-demo --bucket s3://BUCKET
wasmkeep app jobs show nightly --app acme/scheduled-demo --bucket s3://BUCKET --json
wasmkeep app jobs pause nightly --app acme/scheduled-demo --bucket s3://BUCKET
wasmkeep app jobs resume nightly --app acme/scheduled-demo --bucket s3://BUCKET
wasmkeep app jobs run nightly --request-id report-2026-12-28 \
  --app acme/scheduled-demo --bucket s3://BUCKET
```

List selects current once, reads that immutable manifest and makes at most 16
per-job requests concurrently. Each request has a 75-second budget, including
bucket I/O and best-effort cleanup. Results are sorted by job name; unavailable
jobs remain visible with a reason. A reply must name both the selected sequence
and job. Commands never retarget a newer deploy during retries.

Human output shows the schedule, zone, target, paused/enabled state, next planned
time, active run and last result. `--json` includes the full state, including
actual wake time, retry time, missed count and clock-ahead details. Times ending
in `_ms` are Unix milliseconds. Use `show` to distinguish acceptance from
execution: **manual run requested does not mean completed**.

If `show nightly --json` reports `job.last.failed` as true, check the target's
records and any outside provider for `job.last.run.run_id` before repeating
the work. A timeout can leave the target running. If the work is still
needed, use `wasmkeep app jobs run` as above with a **new request ID**.
This starts a new manual run with its own time and run ID. It does not
replay the failed date. If the date matters, reconcile that date in the app.
Check `show` again for the result.

A manual request ID is required and contains 1–128 UTF-8 bytes. The scheduler
retains up to 64 accepted IDs for one day; after expiry, reusing an ID may start
new work. Keep it and reuse it when retrying an uncertain submission. A duplicate request is acknowledged
without creating another run. A busy or paused job refuses a new manual start.
A manual run does not consume a planned occurrence. Pause stops new starts;
an already active call may finish. Resume starts from the next future occurrence.

Mutations record intent before publishing the request. A lost publication or
reply can leave an unknown outcome even when the operation took effect. After a
timeout, check `show` and reuse the same request ID before retrying a manual run.
Accepted manual submissions are recorded as `requested` in
[`app changes`](deploy/changes.md). History excludes the request body and opaque
manual ID. The emergency `--allow-unrecorded` option retains its existing
meaning: try to save intent first, and warn if proceeding without it.

## Timing and version changes

One job has one active run, including retries. After a failure the scheduler
waits and hands the run over again with the same `run_id` if attempts remain.
It saves the start before sending the request. A crash between those steps
can use up an attempt without a delivery. Even the last attempt can end
this way, so the target can receive zero calls. A lost reply can also lead
to duplicate calls. Save the ID with the effect to handle those safely.

After an outage the scheduler selects only the latest missed occurrence.
Starts have deterministic jitter of up to 59 seconds.

UTC needs no zone file. Named zones use rules bundled in the immutable version;
updating the machine's timezone data alone does not change deployed jobs.
The deploy command reads named zones from `/usr/share/zoneinfo` before building
components. Its preview and version writer share those exact bytes, even if the
machine's timezone data changes during the build. Missing or unsupported rules
stop deployment. Redeploy to select new rules.

A nonexistent local time in spring is skipped.
A fixed local hour occurs once in autumn; an unrestricted `*` hour follows real
time through both repeated hours. See the [design](adr/0062-scheduled-jobs-in-a-version.md)
for the exact calendar and retry rules.

A deploy reconciles definitions at a new sequence. Unchanged definitions retain
state and pauses. When the scheduler observes removal, it cancels pending work.
Re-adding the same definition cannot revive that work, even after a restart or
a missed deployment. A rollback selects older definitions at a **higher
sequence**, without rewinding completed runs. A backup
restore brings back the scheduler and target records from that backup; outside
systems are not rewound. Preserve provider idempotency and reason about work
completed after the backup.

## Start a copy safely

Start every node of a test copy with `--no-alarms`. A restore brings back
pending alarms, including manual runs. Without the flag both copies can
send the same report. With it, pending work stays on disk and `app jobs run`
refuses new requests. Ordinary requests can still have side effects.

For the same tenant, app, job and planned date, `run_id` is the same in
both copies, even in different buckets. Give the provider that ID as its
idempotency key.

If `show` says the row belongs to another app, check the destination name.
For an intentional rename, use `wasmkeep actor delete _jobs/NAME` on the
copy, then deploy again. Deletion loses that job's history, pause and
request IDs. Check the target's effects before enabling alarms.

If this node cannot read the scheduler form or digest encoding, `show`
names the problem. `list` marks the job unavailable with the same reason.
The node logs it once and retries with backoff. Use a compatible node.
