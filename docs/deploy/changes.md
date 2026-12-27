# Who changed an app?

Give a name when you deploy. Use a stable account name for automation.

```sh
wasmkeep deploy --bucket s3://example/prod --app acme/shop --operator jo --actor cart=cart.wasm
wasmkeep app changes --bucket s3://example/prod --app acme/shop
```

The table starts with the newest request. The operator is **declared**.
`flag` means `--operator NAME`. Without it, the command takes
`WASMKEEP_OPERATOR` (`environment`), then the local login name (`login`).
A missing or invalid login name appears as `unknown` with source `login`.
A machine name helps tell two runs of a job apart. Neither name proves
who held the bucket keys.

Use an operator name of 1 to 255 bytes. Letters, digits, spaces and `._@+-`
are allowed. Leave out leading or trailing spaces and a leading `+`, `-` or `@`.
An invalid `--operator` or `WASMKEEP_OPERATOR` stops a recorded change.
Never put credentials in names. Secret names are visible in this history.

## Emergency rollback or change

A role set up for 0.24 may have no access to `changes/`. Grant the
[bucket right](buckets.md#change-history) before upgrading. If a rollback
cannot wait for that grant, run it once with `--without-record`.

```sh
wasmkeep deploy --bucket s3://example/prod --app acme/shop --rollback --without-record
```

Use this only when history cannot be written and the change cannot wait.
It also works on other deploys and on `secrets set`, `unset`, `reset` and
`rotate-key`, including `--finish`. With `--all` it covers every app in the run.
The command writes neither intent nor outcome. It warns on stderr and
says so on the last line. No environment variable enables it. Record who
did what and the result in the incident log. Fix the role before the next
change. `assets collect` always requires the grant.

## Find a change

```sh
wasmkeep app changes --bucket s3://example/prod --all --since 2026-12-01 --until 2026-12-31 --csv
wasmkeep app changes --bucket s3://example/prod --app acme/shop --since 2026-12-01T12:00:00Z --json
wasmkeep app changes --bucket s3://example/prod --cluster
```

Choose one scope. `--all` covers all apps. `--cluster` is for changes outside
any app. None of the commands below write there. Both time limits include
the named instant or the whole UTC day. Times come from the writer's clock.
The filters use the request time. `outcome_time` gives the time of the result.
Two machines can disagree. Compare the sequences and request ids too.

Use the original app name with `--app`. JSON is an array. CSV starts with
column names. CSV adds a leading apostrophe to cells that could start
a spreadsheet formula. Each secret is shown as
`scope/name`. CSV separates several names with spaces. `secrets_omitted`
counts names that were invalid or did not fit. Warnings go to stderr.

| Outcome | What to do |
| --- | --- |
| `ok` | The command completed. A deploy can check and repair the same version. Compare the two sequences. |
| `failed` | Check the error kind. A conflict can mean another writer won. Parts of the work may remain. |
| `switched-then-failed` | The new version or secret set became current. Check `step`. A failed change marker can delay pickup for a minute. |
| `unknown` | The switch or tombstone removal got no conclusive answer. Check the bucket before trying again. |
| `unfinished or unknown` | There is an intent alone. The command may still run, have died, or have completed without saving its answer. |
| `unreadable` | The object named by `key` could not be parsed. Check it in the bucket. Other rows are still shown. |

A `failed` outcome with `recreated yes` means the command removed the
tombstone but failed before it could publish the new version. Check
what is current before deploying again. If a delete reply was lost,
retrying `--recreate` still warns about older nodes that need an upgrade.

Check `wasmkeep cluster status` or `wasmkeep secrets list` before acting on
an uncertain result. **Do not repeat a rollback blindly.** A second rollback
may take you back another version. A rollback publishes a new version.
`copy_of` names the one it copied. When writes race, the outcome shows the
last attempt. An intent alone shows the proposed target when known.

## Coverage and retention

- `deploy`, including `--rollback`, `--recreate` and `--replace-lost-version`.
- `assets collect`.
- `secrets set`, `unset`, `reset` and `rotate-key`, including `--finish`.
  A rotation over several apps records each app separately.

Other commands, older binaries, direct bucket writes and work a node does
on its own leave gaps. Reads, declined plans, the test kit and a standalone
server leave no record. An early `--recreate` also leaves none. The CLI
checks the wait, restore fence and upgrade floor before it shows the plan.

Only a write can confirm the right to create an intent. A deploy may
finish its build first. If the bucket refuses the intent, the CLI stops
before uploading the app. A deploy saves its outcome before collecting
old versions. Failure to save the outcome gives a warning.
See [bucket rights](buckets.md#change-history)
and [who can write history](../security.md#operator-history).

A writer tries to remove up to 100 objects older than 13 calendar months
in its scope. It uses the bucket stamps on the new intent and the older
objects. A fast local clock cannot shorten this period. Quiet apps and
buckets that deny deletes can keep older records. Deleting and recreating
the app keeps both lives under its name. An app backup omits this history.
Restoring the app leaves the destination's history alone. Arrange a separate
copy if you need one. See [ADR 0060](../adr/0060-operator-changes.md).
