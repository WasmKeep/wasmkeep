# 0060. Operator changes

- Status: accepted for 0.25
- See [Who changed an app?](../operate/changes.md) and the
  [format rules](0043-rolling-upgrades.md)

## Context

A command can die after it moves `current`. A rollback can succeed and
then fail to tell the nodes. An exit code alone cannot say which happened.
Replacing a shared log would also make two unrelated writers contend.

## Decision

Give each request two objects of its own. Use conditional create for both.
Under the bucket prefix the first key is
`changes/<tenant>/<app>/<time>-<request>`. Use `changes/_cluster/` in
place of the app folder for work outside an app. Time is Unix milliseconds
in UTC, padded to 20 decimal digits. The request id is 16 random hex digits.
Append `.end` to the same key for the outcome.

Escape the tenant and app as in their object keys. Use the same spelling
in the key and the `app` line. For a tenant named `_cluster`, escape the
first underscore as `%5F` in both places. Read the name back for display.

Write the intent after approval and before changing the app. Only this
request uses the key. If a retry finds it already exists, the intent is
saved. Stop on any other create error. Never replace either object.
Write the outcome as soon as the command returns, before collecting old
versions. A failure here gives a warning and leaves the result alone.
An absent outcome proves nothing about the switch.

A role from 0.24 may lack the right to create the intent. In an emergency
an operator can pass `--allow-unrecorded`. Still try to create the intent.
Only a failed create allows a change without one. Warn on stderr and
repeat the warning on the last line. Skip the outcome and pruning.
Drain, fence and accept-loss use one try with the usual client timeout.
No setting or environment variable enables this.

Before a recreate plan, check the restore fence, floor, wait and remaining
keys. The wait uses a temporary clock probe outside the app. Repeat the
checks after approval before raising the floor or removing the tombstone.
If a retry finds the marker and no tombstone, warn about older nodes again.

A deploy proposes a fresh directory and sequence from the read used for
its conditional write. A rollback also names its source. A repair keeps
the current id. If the app was recreated during a first switch, a new
proposal gets a new id and starts with no step.

A secret writer chooses a sequence above both current and any orphan.
A retry of a successful switch can get HTTP 412. Read `secrets/current`
back. If it names this writer's object, announce the change. If the sequence
is lower or absent, the condition failed. A higher sequence may have
replaced this switch. Leave its result unknown. A failed read also
leaves it unknown.
Keep one intent across retries. Give the last target in the outcome.
A connection check or data key wrap can write before a sequence is known.
In that case only the outcome carries the target.

## Stored form

UTF-8 lines end in LF. The first line of each object is
`wasmkeep-change 1`. A later positive number keeps every known line's
meaning. Split at the first space and skip unknown lines. Each object
fits in 4 MiB. An example intent follows.

```text
wasmkeep-change 1
time 1796083200000
app acme/shop
operation secrets-set
operator Jo Lee
source flag
machine builder
cli 0.25.0
request 7860d4a3e87fc911
sequence_from 3
sequence_to 5
secrets 1
```

Its neighbour ends the same request.

```text
wasmkeep-change 1
time 1796083200420
outcome switched-then-failed
step change-marker
sequence_from 3
sequence_to 5
error bucket
```

The first eight fields of the intent are required. `app` can be `_cluster`.
Only `node` repeats. A source can be any valid label. Today the writer
uses `flag`, `environment` and `login`. Use the [operator name rules](../operate/changes.md)
for labels. Write `unknown` for an invalid machine name or CLI version.

The [command table](../operate/changes.md#what-the-cli-records) gives
each operation word and its fields. Use one cluster record for a command
over the prefix. Record `backup restore`, its resume and its abort in the
target bucket. The undo copy belongs to the same request.

Exclude `backup create` and `backup prune`. A missing history grant must
never stop a scheduled backup. Create only reads the source. The archive
already lists the runs and their start times. Prune only opens the archive.
It needs no app credentials or new arguments.

For `set`, `unset` and `reset`, pass only the requested count to the
recorder. Write one `secrets N` line in the intent. Count every name
given to `unset`, even if absent. Rotation carries no secret count.

Anyone who can read the bucket can read these records without the key.
[ADR 0016](0016-secrets-in-the-bucket.md) keeps secret names and values
private from that reader. A connection binding is a secret name too.
Leave out scopes, classes and hashes of secrets. A reader could guess a
name and compare its hash.

Write one `node` line per node id. The reader lists these as `nodes`.
Actor keys already show the class and actor names. For actor commands,
escape `class` and `actor` as actor key segments. Keep the whole name even for long keys.
Floors are major.minor. The archive id is the run id.

Escape each version id as one object key segment. Both the old hashes and
the random ids are 16 lowercase hex digits and pass through unchanged.
Numbers are decimal. No previous object means no `_from` field.

Both objects carry their own `time`. An outcome is `ok`, `requested`, `failed`,
`unknown` or `switched-then-failed`. The last names the `step` that failed.
Use `requested` when nodes still have to do the work.
When the command removed a tombstone, the outcome adds `recreated yes`.
An error contributes its kind only. Leave out values, command lines,
connection strings, environment dumps and provider messages.

Join by key. If either object cannot be parsed, show `unreadable` with
that object's key and continue. Keep the intent if only the outcome
is unreadable.
Never display the broken text.

## Consequences

The record costs two creates and a listing. Compare the bucket's
`Last-Modified` on the new intent with each object's stamp in that scope.
Try to delete up to 100 objects older than 13 calendar months. Skip removal
if the new stamp is missing. A listing or delete failure leaves the change
alone. A reader may race a removal.

This is a CLI-only form. It needs no floor or capability word. Older
commands ignore the prefix. Deletion and restore keep the existing history.
App backups omit it. A bucket writer can invent a record. Keep a separate protected
copy if the operator must be unable to rewrite history.
