# Who changed an app?

WasmKeep records each deploy, rollback, drain and other change in the bucket.
`wasmkeep app changes` shows who asked for what, when, and how it ended.

```sh
wasmkeep app changes --bucket s3://example/prod --app acme/shop
```

The newest is first. To have your name in it, give one when you change something:

```sh
wasmkeep deploy --bucket s3://example/prod --app acme/shop --operator jo --actor cart=cart.wasm
```

**The name is declared, not proven.** Anyone with the bucket's keys can write any
name. The `source` column says where it came from:

| `source` | From |
| --- | --- |
| `flag` | `--operator NAME` |
| `environment` | `WASMKEEP_OPERATOR`. Good for automation |
| `login` | The local login name, or `unknown` |

A name has 1 to 255 bytes: letters, digits, spaces and `._@+-`. It cannot begin
or end with a space, or begin with `+`, `-` or `@`. An invalid name stops the
command. Never put a password or a key in it.

## Find a change

```sh
wasmkeep app changes --bucket s3://example/prod --all --since 2026-12-01 --until 2026-12-31 --csv
wasmkeep app changes --bucket s3://example/prod --app acme/shop --since 2026-12-01T12:00:00Z --json
wasmkeep app changes --bucket s3://example/prod --cluster
```

- Choose one: `--app` for an app, deleted or not; `--all` for every app;
  `--cluster` for changes to nodes, or to all apps at once.
- `--since` and `--until` take a UTC day or an exact time, and include it. They
  compare the time of the request, by the clock of the machine that asked. Two
  machines can disagree.
- `outcome_time` is when the result came.
- `secrets` counts the names that a command asked to set, unset or reset. The
  record never holds secret names or values. `wasmkeep secrets list` shows the
  current names.
- CSV puts an apostrophe before a cell that a spreadsheet could take for a
  formula.

## What the outcome means

| Outcome | Meaning | Do |
| --- | --- | --- |
| `ok` | It is done | Nothing |
| `requested` | The nodes were asked, and go on with it | Follow it, as below |
| `failed` | It did not work. Part of it may be done | Read the error kind. `conflict`: somebody else changed it first. `refused`: a check said no |
| `switched-then-failed` | The new version or secrets **went in**, and a later step failed | Read `step`. `superseded`: another deploy has replaced them already. Otherwise they are current. Nodes can take a minute to notice |
| `unknown` | The bucket gave no clear answer | Check the bucket before you try again |
| `unfinished or unknown` | Only the request was saved. The command may be running, may have died, or may have worked | Check the current state |
| `unreadable` | The record is damaged | Look at the object named by `key` |

**Do not repeat a rollback when its result is uncertain.** A second one can go
back one version more. Run `wasmkeep cluster status` first. `copy_of` names the
version that a rollback copied.

To follow a `requested` change:

| Change | Look at |
| --- | --- |
| Drain | `wasmkeep cluster status`, until `drained` |
| Actor move | `wasmkeep actor where` |
| Job run | `wasmkeep app jobs show` |
| Encryption, key rotation, `state was-restored` | `wasmkeep cluster status` and `wasmkeep state status --history`. Then run the matching `--finish` |
| Actor delete or restore | Run it again with `--resume` and the operation id that it printed. The request id in the history is another one |

The record is not updated by what the nodes do later.

`failed` with `recreated yes`: `deploy --recreate` removed the mark of the
deleted app, but published no version. Check what is current before you deploy
again.

## Emergency rollback or change

A command first saves its request. If the bucket refuses that, the command stops
before it changes anything. So grant the
[right on `changes/`](../deploy/buckets.md#rights-for-the-record-of-changes) in advance.

If a rollback cannot wait for the grant, run it once without a record:

```sh
wasmkeep deploy --bucket s3://example/prod --app acme/shop --rollback --allow-unrecorded
```

The flag works for every command in the [table below](#what-the-cli-records). It
still tries to save the request, warns if it could not, and then goes on. Write
the change in your own incident log, and mend the grant.

## What the CLI records

Each record has the time, the app or cluster, the operation, the operator and
its source, the machine, the CLI version and a request id. Some have more fields.
Counts are what was asked for, not what was done.

| Command | Operation | Extra fields |
| --- | --- | --- |
| `deploy` | `deploy` | `version_from`, `version_to`, `sequence_from`, `sequence_to` |
| `deploy --rollback` | `rollback` | The same, and `copy_of` |
| `deploy --recreate` | `recreate` | The same as `deploy`, and `recreated` |
| `deploy --replace-lost-version` | `replace-lost-version` | The same as `deploy` |
| `assets collect` | `assets-collect` | `retention_seconds` |
| `secrets set`, `unset`, `reset` | `secrets-set`, `secrets-unset`, `secrets-reset` | `secrets`, `sequence_from`, `sequence_to` |
| `secrets rotate-key` | `secrets-rotate-key` | Sequences for one app, `apps` for `--all` |
| `secrets rotate-key --finish` | `secrets-rotate-finish` | `apps` for `--all` |
| `certificate retry` | `certificate-retry` | |
| `certificate retry --new-account` | `certificate-new-account` | |
| `state seal --yes` | `state-seal` | |
| `state seal --finish` | `state-seal-finish` | |
| `state seal --files --links-only` | `state-seal-files-links` | |
| `state seal --files --give-up` | `state-seal-files-give-up` | |
| `state seal --files --yes` | `state-seal-files` | |
| `state seal --files --finish` | `state-seal-files-finish` | |
| `state seal --rewrite-current` | `state-rewrite-current` | |
| `state rotate-key --yes` | `state-rotate-key` | |
| `state rotate-key --finish` | `state-rotate-finish` | |
| `state try-copy` | `state-try-copy` | |
| `state was-restored --yes` | `state-was-restored` | `actors` |
| `state give-up-sealing --yes` | `state-give-up-sealing` | |
| `cluster drain`, `undrain`, `fence`, `forget` | `cluster-drain`, `cluster-undrain`, `cluster-fence`, `cluster-forget` | `nodes` |
| `cluster upgrade finalize --yes` | `cluster-upgrade-finalize` | `floor_from` if shared, `floor_to`, `apps` |
| `actor move` | `actor-move` | `class`, `actor`, `nodes` |
| `actor delete` | `actor-delete` | `class`, `actor` |
| `actor delete --resume` | `actor-delete-resume` | `class`, `actor` |
| `actor restore` | `actor-restore` | `class`, `actor`, `archive_id` for a backup |
| `actor restore --resume` | `actor-restore-resume` | `class`, `actor` |
| `actor accept-loss` | `actor-accept-loss` | `class`, `actor` and `nodes` if given, `actors` |
| `app delete` | `app-delete` | |
| `app delete --resume` | `app-delete-resume` | |
| `app format --enable` | `app-format-enable` | |
| `app jobs pause`, `resume`, `run` | `job-pause`, `job-resume`, `job-run` | `class`, `actor`, `sequence_from`, `sequence_to` |
| `map repair --yes` | `map-repair` | `maps` |
| `backup restore` | `backup-restore` | `archive_id`, the run id in `backup list` |
| `backup restore --resume` | `backup-restore-resume` | `archive_id` if known |
| `backup restore --abort` | `backup-restore-abort` | `archive_id` |

**Not recorded:**

- commands that only read, previews, dry runs and plans that you declined;
- `backup create`, `prune`, `list` and `verify`, and `feed`: they work with less
  access, and write elsewhere;
- `new`, `build`, `dev`, `serve` and `secrets new-key`;
- what the nodes do by themselves;
- a command that refuses before its first write;
- changes made with an older `wasmkeep`, or directly in the bucket.

## Who can read it, and for how long

**Actor names can be personal data, and the record keeps them in full.** Anyone
with `s3:GetObject` on a record can read it. The command also needs
`s3:ListBucket`. Give these only to operators who need the history, and protect
exports in the same way.
[Who can write or forge a record](../reference/security.md#operator-history).

Records of an app are under `changes/TENANT/APP/`; those of nodes and of all apps
at once under `changes/_cluster/`. They stay when the app is deleted.

Records older than 13 months are removed, up to 100 at a time, when the next
change is made. Those of a quiet app, or in a bucket that denies deletes, stay
longer. **A backup of the app does not contain them.** Copy them yourself if you
need them. [Why it works this way](../adr/0060-operator-changes.md).
