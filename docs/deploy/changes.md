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
Keep credentials out of operator and machine names.

This history shows neither secret names nor values. That includes
connection names and URLs. With the app's secrets key, use
`wasmkeep secrets list` to see the current names.

## Emergency rollback or change

Grant the
[bucket right](buckets.md#change-history) on `changes/` before running recorded commands. If a rollback
cannot wait for that grant, run it once with `--allow-unrecorded`.

```sh
wasmkeep deploy --bucket s3://example/prod --app acme/shop --rollback --allow-unrecorded
```

Every command in the [table](#what-the-cli-records) tries to save its
intent first, even with this flag. If the create fails, the flag lets
the command continue. The CLI warns on stderr and repeats the warning
on the last line. It skips the outcome and cleanup. A lost reply can
leave an intent alone. An invalid operator name still stops the command.

Drain, fence and accept-loss give the intent one try with the normal
client timeout. No environment variable enables the flag. If you see
the warning, write the details in the incident log and fix the grant.

## Find a change

```sh
wasmkeep app changes --bucket s3://example/prod --all --since 2026-12-01 --until 2026-12-31 --csv
wasmkeep app changes --bucket s3://example/prod --app acme/shop --since 2026-12-01T12:00:00Z --json
wasmkeep app changes --bucket s3://example/prod --cluster
```

Choose one scope. `--all` covers all apps. `--cluster` is for changes outside
any app and for work across the prefix. Both time limits include
the named instant or the whole UTC day. Times come from the writer's clock.
The filters use the request time. `outcome_time` gives the time of the result.
Two machines can disagree. Compare the sequences and request ids too.

Use the original app name with `--app`. JSON is an array. CSV starts with
column names. CSV adds a leading apostrophe to cells that could start
a spreadsheet formula. Warnings go to stderr.

In the table, JSON and CSV, `secrets` counts the entries requested by
`set`, `unset` or `reset`. For example, asking to unset two names counts
as two even if only one existed.

| Outcome | What to do |
| --- | --- |
| `requested` | The command asked for work. Check progress on the nodes. |
| `ok` | The command completed. A deploy can check and repair the same version. Compare the two sequences. |
| `failed` | Check the error kind. A conflict can mean another writer won. Parts of the work may remain. |
| `switched-then-failed` | The new version or secret set became current. Check `step`. A failed change marker can delay pickup for a minute. |
| `unknown` | The switch or tombstone removal got no conclusive answer. Check the bucket before trying again. |
| `unfinished or unknown` | There is an intent alone. The command may still run, have died, or have completed without saving its answer. |
| `unreadable` | The object named by `key` could not be parsed. Check it in the bucket. A damaged outcome leaves the intent visible. |

For a drain, watch `cluster status` for `drained`. For a move, check
`actor where`. For sealing, rotation or `state was-restored`, check
`cluster status` and `state status --history`. Run the matching
`--finish` when conversion ends. For an actor delete or restore still
pending, use `--resume` with the operation id printed by the command.
The history request id is separate. Later work by nodes never changes
the original outcome.

A `failed` outcome with `recreated yes` means the command removed the
tombstone but failed before it could publish the new version. Check
what is current before deploying again. If a delete reply was lost,
retrying `--recreate` still warns about older nodes that need an upgrade.

Check `wasmkeep cluster status` or `wasmkeep secrets list` before acting on
an uncertain result. **Do not repeat a rollback blindly.** A second rollback
may take you back another version. A rollback publishes a new version.
`copy_of` names the one it copied. When writes race, the outcome shows the
last attempt. An intent alone shows the proposed target when known.

## What the CLI records

Each row gives the request time, app or cluster, operation, operator,
source, machine, CLI version and request id. The result adds its own
time and outcome. An error adds its kind. The table lists extra fields
when known. A count describes the targets selected before the work.
A failed command can have changed some of them.

| Command | Operation | Extra fields |
| --- | --- | --- |
| `deploy` | `deploy` | `version_from`, `version_to`, `sequence_from`, `sequence_to` |
| `deploy --rollback` | `rollback` | Deploy fields and `copy_of` |
| `deploy --recreate` | `recreate` | Deploy fields and `recreated` |
| `deploy --replace-lost-version` | `replace-lost-version` | Deploy fields |
| `assets collect` | `assets-collect` | `retention_seconds` |
| `secrets set` | `secrets-set` | `secrets`, `sequence_from`, `sequence_to` |
| `secrets unset` | `secrets-unset` | Same as set |
| `secrets reset` | `secrets-reset` | Same as set |
| `secrets rotate-key` | `secrets-rotate-key` | Sequences for one app, `apps` for `--all` |
| `secrets rotate-key --finish` | `secrets-rotate-finish` | `apps` for `--all` |
| `certificate retry` | `certificate-retry` | None |
| `certificate retry --new-account` | `certificate-new-account` | None |
| `state seal --yes` | `state-seal` | None |
| `state seal --finish` | `state-seal-finish` | None |
| `state seal --files --links-only` | `state-seal-files-links` | None |
| `state seal --files --give-up` | `state-seal-files-give-up` | None |
| `state seal --files --yes` | `state-seal-files` | None. The result is `requested`: the nodes go on with it |
| `state seal --files --finish` | `state-seal-files-finish` | None |
| `state seal --rewrite-current` | `state-rewrite-current` | None |
| `state rotate-key --yes` | `state-rotate-key` | None |
| `state rotate-key --finish` | `state-rotate-finish` | None |
| `state try-copy` | `state-try-copy` | None. It saves the date of the check. |
| `state was-restored --yes` | `state-was-restored` | `actors` |
| `state give-up-sealing --yes` | `state-give-up-sealing` | None |
| `cluster drain` | `cluster-drain` | `nodes` |
| `cluster undrain` | `cluster-undrain` | `nodes` |
| `cluster fence` | `cluster-fence` | `nodes` |
| `cluster forget` | `cluster-forget` | `nodes` |
| `cluster upgrade finalize --yes` | `cluster-upgrade-finalize` | `floor_from` if shared, `floor_to`, `apps` |
| `actor move` | `actor-move` | `class`, `actor`, `nodes` |
| `actor delete` | `actor-delete` | `class`, `actor` |
| `actor delete --resume` | `actor-delete-resume` | `class`, `actor` |
| `actor restore` | `actor-restore` | `class`, `actor`, `archive_id` for a backup |
| `actor restore --resume` | `actor-restore-resume` | `class`, `actor` |
| `actor accept-loss` | `actor-accept-loss` | `class` and `actor` if named, `nodes` if supplied, `actors` shown |
| `app delete` | `app-delete` | None |
| `app delete --resume` | `app-delete-resume` | None |
| `app format --enable` | `app-format-enable` | None |
| `map repair --yes` | `map-repair` | `maps` |
| `backup restore` | `backup-restore` | `archive_id` |
| `backup restore --resume` | `backup-restore-resume` | `archive_id` if the journal remains |
| `backup restore --abort` | `backup-restore-abort` | `archive_id` |

A prefix-wide command writes one request in `changes/_cluster/`. This
includes secret rotation with `--all` and an upgrade without `--app`.
Node commands use that folder too.
A process drain names each node it selected. A single app uses
`changes/TENANT/APP/`. Deleting the app leaves these records in place.
The delete itself stays in the history.

`backup restore`, `--resume` and `--abort` record the change in the
destination named by `--bucket`. An undo copy is part of the restore.
The archive id is the run id from `backup list`.

**Actor names can be personal data.** The record keeps the full name
to identify the actor. Key escapes are reversible. Anyone with
`s3:GetObject` on a record can read it. The CLI also needs
`s3:ListBucket` for its scope. Limit these grants to operators who
need the history. Apply the same limits to exports and copies.

| Excluded command or mode | Why |
| --- | --- |
| Previews, dry runs and declined plans | No change was approved. This includes map repair and upgrade validation without `--yes`. |
| `inspect`, `app usage`, `app files`, `app changes`, `app format` without `--enable` | They read the bucket or local data. `app files --probe` writes one scratch object and deletes it. |
| `actor list`, `where`, `history`, `export`, `sql`, `map check` | They inspect data. A check may ask a node for an answer. |
| `secrets list`, `state status`, `cluster status`, `cluster upgrade status`, `cluster verify` | They report on existing state. |
| `cluster diagnose` and scratch probes | Test objects are temporary. |
| `backup create` | It only reads the app bucket. A scheduled backup must work with read access alone. The archive lists when each run started. |
| `backup prune` | It only opens the archive. Scheduled jobs need no app credentials or new arguments. |
| `backup list`, `backup verify` | They inspect an archive. Verification can save its report there. |
| `feed`, `feed compact` | They write to an export destination. |
| `secrets new-key`, `new`, `build` | They create local files. |
| `serve`, `dev`, `test-kit`, `test-kit-node`, `test-kit-deploy` | Node activity, local development and tests are outside this history. |

Older binaries and direct bucket writes can leave gaps. A command can
also stop before its first write. For example, `deploy --recreate`
checks the wait, restore fence and upgrade floor before showing a plan.

A command that finds a reason to refuse before its first write leaves no
record, and nothing else either. Where the check and the write are one
step, as in `app delete`, the record says `failed` with the kind `refused`.

## Retention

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
A restore keeps earlier records at the destination and adds its own.
Back up the history separately if you need a copy.
See [ADR 0060](../adr/0060-operator-changes.md).
