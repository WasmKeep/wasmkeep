# 0060. Operator changes

- Status: accepted for 0.25
- See [Who changed an app?](../deploy/changes.md) and the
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

Write intent after approval and before the first mutation. Without an
acknowledgement stop. Never replace an object, even after a lost answer.
Append the outcome after the command. Failure here warns and leaves the
command's result alone. A reader joins by key. It cannot infer failure
from an absent outcome. A lost reply to a switch can be settled by reading
back the unique version. If still in doubt, write `unknown`.

The CLI supplies the recorder. A deploy proposes the directory and sequence
from the read used in its conditional write. A rollback also names its source.
A secret writer chooses a sequence above both current and any orphan.
A retry keeps the intent and gives its last target in the outcome. A
connection check or data key wrap can write before a sequence is known.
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
secret cart/TOKEN
sequence_from 3
sequence_to 5
```

Its neighbour ends the same request.

```text
wasmkeep-change 1
outcome switched, then failed at change-marker
sequence_from 3
sequence_to 5
error bucket
```

The first eight fields of the intent are required. `app` can be `_cluster`.
The sources are `flag`, `environment` and `login`. Only `secret` repeats.
The writer takes the following fields from typed inputs.

| Operation | Other fields when known |
| --- | --- |
| `deploy`, `rollback`, `recreate`, `replace-lost-version` | `version_from`, `version_to`, `sequence_from`, `sequence_to`, `copy_of` for rollback |
| `assets-collect` | `retention_seconds` |
| `secrets-set`, `secrets-unset`, `secrets-reset` | `secret` per supplied scope and name, `sequence_from`, `sequence_to` |
| `secrets-rotate-key`, `secrets-rotate-finish` | Sequences if the command writes a new set |

When the command removed a tombstone, the outcome adds `recreated yes`.
Numbers are decimal. No previous object means no `_from` field.
`outcome` is `ok`, `failed`, `unknown` or `switched, then failed at`
followed by the step. An error contributes its kind only. No input values,
command lines, connection strings, environment dumps or provider messages
are copied. Names are public to a reader of this prefix.

## Consequences

The record costs two creates, plus a listing and best effort removal of up
to 100 objects older than 13 months in the same scope. Listing or removal
can fail without failing the change. A reader may race a removal.

This is a CLI-only form. It needs no floor or capability word. Older
commands ignore the prefix. App deletion, backup and restore operate
elsewhere. A bucket writer can invent a record. A separate protected copy
is needed if the operator must be unable to rewrite history.
