# Who changed an app?

Give a name when you deploy. Use a stable account name for automation.

```sh
wasmkeep deploy --bucket s3://example/prod --app acme/shop --operator jo --actor cart=cart.wasm
wasmkeep app changes --bucket s3://example/prod --app acme/shop
```

The table starts with the newest request. The operator is **declared**.
`flag` means `--operator NAME`. Without it, the command takes
`WASMKEEP_OPERATOR` (`environment`), then the local login name (`login`).
A missing login name appears as `unknown`. A machine name helps tell two
runs of a job apart. Neither name proves who held the bucket keys.

Use a name of up to 255 bytes. Letters, digits, spaces and `._@+-` are
allowed. Avoid leading or trailing spaces and a leading `+`, `-` or `@`.
Never put credentials in names. Secret names are visible in this history.

## Find a change

```sh
wasmkeep app changes --bucket s3://example/prod --all --since 2026-12-01 --until 2026-12-31 --csv
wasmkeep app changes --bucket s3://example/prod --app acme/shop --since 2026-12-01T12:00:00Z --json
wasmkeep app changes --bucket s3://example/prod --cluster
```

Choose one scope. `--all` covers all apps. `--cluster` is for changes outside
any app. None of the commands below write there. Both time limits include
the named instant or the whole UTC day. Times come from the writer's clock.
Two machines can disagree. Compare the sequences and request ids too.

JSON is an array. CSV starts with column names. Each secret is shown as
`scope/name`. CSV separates several names with spaces. Warnings go to stderr.

| Outcome | What to do |
| --- | --- |
| `ok` | The command completed. A deploy can check and repair the same version. Compare the two sequences. |
| `failed` | Check the error kind. A conflict can mean another writer won. Parts of the work may remain. |
| `switched, then failed at …` | The new version or secret set became current. Check the named step. A failed change marker can delay pickup for a minute. |
| `unknown` | The switch got no conclusive answer. Check the bucket before trying again. |
| `unfinished or unknown` | There is an intent alone. The command may still run, have died, or have completed without saving its answer. |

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
server leave no record. A refusal before the first write can leave none.

A missing right to create an intent stops the change. Failure to save
the outcome gives a warning. See [bucket rights](buckets.md#change-history)
and [who can write history](../security.md#operator-history).

History stays under `changes/` for 13 calendar months. A writer tries to
remove up to 100 expired objects in its scope. Quiet apps and buckets that
deny deletes can keep older records. Deleting and recreating the app keeps
both lives under its name. An app backup omits this history. Restoring the
app leaves the destination's history alone. Arrange a separate copy if you
need one. See [ADR 0060](../adr/0060-operator-changes.md).
