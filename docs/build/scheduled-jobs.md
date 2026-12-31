# Scheduled jobs

Call an actor at fixed times: a nightly report, an hourly cleanup. You write a
schedule in the project file, and an ordinary handler.

**You need a [versioned app](../deploy/deploying.md).** Finish its upgrade
first, on nodes that all support jobs. `wasmkeep dev` and a server without an
app version do not run schedules.

## Declare a job

```toml
[jobs.nightly]
cron = "0 3 * * *"
timezone = "UTC"
actor = "reports/main"
path = "/daily"
```

| Key | Meaning |
| --- | --- |
| `cron` | Five fields, down to the minute, with lists, ranges and steps |
| `timezone` | `UTC` by default |
| `actor` | An actor of a class with `access = "internal"`, in this project |
| `path` | Where the `POST` goes |
| `attempts` | How often one run is tried: 1 to 100, 12 by default |
| `timeout_seconds` | How long to wait for one attempt: 1 to 25, 25 by default |

An app can have 256 jobs. See the [project file](../reference/project-file.md)
for the names.

## Write the handler

The actor gets a `POST` with this body:

```json
{
  "job": "nightly",
  "scheduled_ms": 1798412400000,
  "attempt": 1,
  "run_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "manual": false
}
```

`scheduled_ms` is the planned time. `run_id` stays the same when a run is tried
again.

**A run can reach your actor more than once, or never.** So:

- **Save `run_id` with the result,** in one durable transaction. When the same
  ID comes again, give the saved answer. Keep the IDs for as long as a retry or
  a restored backup can bring one back.
- **For an outside provider,** send `run_id` as the idempotency key.
- **For long work,** start a [workflow](workflows.md) and answer.

**Check who calls.** Other actors and the front can reach an internal class too.
The caller must have your tenant, the class `_jobs` and the job's name, here
`nightly`. A client cannot forge it.

The same report in each language: [Rust](../../examples/scheduled-job),
[TypeScript](../../examples/ts-scheduled-job),
[Python](../../examples/py-scheduled-job),
[Go](../../examples/go-scheduled-job), [C](../../examples/c-scheduled-job) and
[Zig](../../examples/zig-scheduled-job). They keep every ID forever.

## Inspect and control a job

```sh
wasmkeep app jobs list --app acme/scheduled-demo --bucket s3://BUCKET
wasmkeep app jobs show nightly --app acme/scheduled-demo --bucket s3://BUCKET --json
wasmkeep app jobs pause nightly --app acme/scheduled-demo --bucket s3://BUCKET
wasmkeep app jobs resume nightly --app acme/scheduled-demo --bucket s3://BUCKET
wasmkeep app jobs run nightly --request-id report-2026-12-28 \
  --app acme/scheduled-demo --bucket s3://BUCKET
```

For an encrypted app, add `--secrets-key`. These changes are recorded in
[`app changes`](../operate/changes.md).

- **`run` only asks for a run.** Look at `show` to see that it finished. A
  paused or busy job refuses.
- **`--request-id`** is a name you choose, up to 128 bytes. If a command times
  out, look at `show`, then repeat it **with the same ID** within a day: it does
  not start a second run. After 64 IDs in a day, `run` refuses new ones.
- **`pause`** stops new runs. One that is running can finish. **`resume`** waits
  for the next planned time.
- A job that did not answer is in the list with the reason.

### When a run failed

`job.last.failed` is true in `show nightly --json`.

1. Look for `job.last.run.run_id` in your actor's data and at the provider.
   After a timeout, the work may have been done, or still be running.
2. If the work is still needed, use `run` with a **new** request ID.

This is a new run, with its own ID and today's time. It does not repeat the
failed date: if the date matters, handle it in your app. The next planned run
still happens.

## When jobs run

- **One run at a time** for each job, retries included.
- **A start can be up to 59 seconds late,** on purpose, to spread the load.
- **After an outage,** only the latest missed time runs.
- **A crash can use up an attempt** before your actor is called.
- **Daylight saving:** a local time that does not exist in spring is skipped. A
  fixed hour that comes twice in autumn runs once; with `*` as the hour, both
  hours count.
- **Time zone rules** are read from `/usr/share/zoneinfo` at the deploy, and
  kept in the version. Deploy again to get new rules. If they are missing, the
  deploy stops.

## Deploy, roll back and restore

- A job that did not change keeps its state and its pause. One that you remove
  is cancelled for good, even if you add it again.
- A rollback brings the old schedule back. It does not repeat finished runs.
- A restored backup brings back the jobs and your data of that moment, not those
  of a provider. Check what was done since.
- **Start every node of a test copy with `--no-alarms`.** Otherwise the copy
  sends the same reports as the original. Ordinary requests still work there,
  and `app jobs run` is refused. The same planned run has the same `run_id` in
  both copies.
- If you renamed an app on purpose and `show` says that the job belongs to
  another app, run `wasmkeep actor delete _jobs/NAME` on the copy, then deploy.
  **This deletes the job's history, pause and request IDs.** Check what ran
  before you turn alarms on.
- If `show` says that the node cannot read the stored job, use a newer node.

[ADR 0062](../adr/0062-scheduled-jobs-in-a-version.md) has the exact rules.
