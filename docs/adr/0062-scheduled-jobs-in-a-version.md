# 0062. Scheduled jobs in a version

Accepted, 2026-12-28. Stored form only. Publication stays off.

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
fields and none at either end. The job sends a POST with no body.
The path can include a query. It starts with exactly one slash and
takes up to 1,024 bytes of printable ASCII. Omit spaces and `#`.

Write both numbers in decimal without signs or leading zeros.
Allow 1 to 100 attempts, including the first. The default is 12.
Each attempt gets 1 to 25 seconds. The default is 25 seconds.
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

## Rollout

[ADR 0043](0043-rolling-upgrades.md) requires a floor of at least 0.26
and the word `jobs` from every live node of the app. Only a node that
runs jobs may say it. This build never does.

This build can inspect and back up 11. It refuses to install it even
with every node stopped. It refuses a deploy over it, a rollback from
or to it, and a restore that would install or keep it. A node stops at
startup. A follower keeps its previous version, reports unready and
retries. A reader of 0.25 refuses the header itself.
